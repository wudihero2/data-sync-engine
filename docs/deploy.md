# 離線企業叢集部署指南（Docker / Helm / KEDA / MinIO）

本文件說明如何在無對外網路（air-gapped）的公司 Kubernetes 叢集中，建置並部署 `doris-sync-engine`（包含 `dse-server`、`dse-worker` 與 `dse` CLI）。支援兩種協調模式（`pg` 與 `k8s`）、MinIO S3 `StateStore`，以及選配的 KEDA 自動擴縮。

## 1. 部署前準備與離線打包（Image Mirror 與 Bundle）

### 1.1 鏡像 Base Images 與 Oracle Instant Client

[Dockerfile](../deploy/docker/Dockerfile) 採三階段建置，所有基礎映像皆固定版本標籤（tag），離線環境請先將以下檔案同步至公司內部 Registry 與靜態檔案鏡像站：

| 用途 | 預設官方映像 / 來源 | 說明 |
|---|---|---|
| Rust 建置環境 | `rust:1.95.0-bookworm` | 對應 workspace `rust-version = "1.95"` 與 Debian 12 glibc |
| Runtime 基礎映像 | `debian:12.10-slim` | 精簡執行期映像，相容 Oracle Instant Client 23ai（需 `libaio1`） |
| Oracle Instant Client | `https://download.oracle.com/otn_software/linux/instantclient/2360000/instantclient-basiclite-linux.x64-23.6.0.24.10.zip` | 官方 Basic Lite 23ai，建置時必須提供驗證過的 SHA-256 checksum |

在可連線的跳板機或 CI 節點先完成以下準備，再搬移至內網：

1. 鏡像基礎映像至公司內部 Registry（範例為 `registry.corp.local/mirror`）：

```sh
docker pull rust:1.95.0-bookworm
docker tag rust:1.95.0-bookworm registry.corp.local/mirror/rust:1.95.0-bookworm
docker push registry.corp.local/mirror/rust:1.95.0-bookworm

docker pull debian:12.10-slim
docker tag debian:12.10-slim registry.corp.local/mirror/debian:12.10-slim
docker push registry.corp.local/mirror/debian:12.10-slim
```

2. 下載官方 Oracle Instant Client zip，計算並核對官方 SHA-256 後，上傳至公司內部 artifact mirror（例如 `https://mirror.corp.local/oracle/instantclient-basiclite-linux.x64-23.6.0.24.10.zip`）：

```sh
sha256sum instantclient-basiclite-linux.x64-23.6.0.24.10.zip
```

3. 若建置機完全離線，請先於可連網環境執行 `cargo vendor` 並設定 `.cargo/config.toml` 指向 vendor 目錄，再傳入 `--build-arg CARGO_OFFLINE=--offline`。

### 1.2 建置並推送 `doris-sync-engine` 映像

`ORACLE_IC_SHA256` 為必填參數，未替換預設 placeholder 時建置會直接中止：

```sh
docker build \
  -f deploy/docker/Dockerfile \
  --build-arg RUST_IMAGE=registry.corp.local/mirror/rust:1.95.0-bookworm \
  --build-arg DEBIAN_IMAGE=registry.corp.local/mirror/debian:12.10-slim \
  --build-arg ORACLE_IC_URL=https://mirror.corp.local/oracle/instantclient-basiclite-linux.x64-23.6.0.24.10.zip \
  --build-arg ORACLE_IC_SHA256=<請填入驗證過的64碼SHA256> \
  -t registry.corp.local/dse/doris-sync-engine:0.1.0 \
  .

docker push registry.corp.local/dse/doris-sync-engine:0.1.0
```

若需要離線 tar 檔搬運，可使用 `docker save` / `ctr images import`：

```sh
docker save registry.corp.local/dse/doris-sync-engine:0.1.0 -o dse-0.1.0.tar
```

### 1.3 打包離線 Helm Chart

```sh
helm package deploy/helm/dse -d ./dist
# 產出 dist/dse-0.1.0.tgz，與映像 tar 一併搬移至內網即可離線安裝
```

---

## 2. 預先建立 Kubernetes Secrets（嚴禁明文寫入 values）

本 Helm Chart 全面採用 `existingSecret` 模式，不會建立任何 `Secret` 物件，也禁止在 `values.yaml` 填入密碼、連線帳密或 Token。安裝前請先於目標 namespace（例如 `dse`）建立所需 Secrets：

```sh
kubectl create namespace dse

# 1. Console Session 簽章金鑰（至少 32 bytes 隨機值）
kubectl -n dse create secret generic dse-session-secret \
  --from-literal=session_secret="$(openssl rand -hex 32)"

# 2. PostgreSQL 連線字串（pg 模式必填）
kubectl -n dse create secret generic dse-postgres-secret \
  --from-literal=pg_url="postgres://dse_app:<STRONG_PASSWORD>@pg-ha.db.svc:5432/dse?sslmode=require"

# 3. 首次安裝建立管理員帳號（上線後請關閉 secrets.bootstrapAdmin.enabled 並刪除此 Secret）
kubectl -n dse create secret generic dse-bootstrap-admin \
  --from-literal=username="dse-admin" \
  --from-literal=password="<INITIAL_ADMIN_PASSWORD>"

# 4. Oracle 與 Doris 憑證（依 SecretProvider 參照的環境變數命名）
kubectl -n dse create secret generic dse-oracle-secret \
  --from-literal=DSE_ORACLE_MFGA_PASS="<ORACLE_MFGA_PASSWORD>" \
  --from-literal=DSE_ORACLE_MFGB_PASS="<ORACLE_MFGB_PASSWORD>"

kubectl -n dse create secret generic dse-doris-secret \
  --from-literal=DSE_DORIS_PASSWORD="<DORIS_PASSWORD>"

# 5. K8s Lease 模式內部 RPC 共用密鑰（k8s 模式必填）
kubectl -n dse create secret generic dse-rpc-secret \
  --from-literal=token="$(openssl rand -hex 32)"

# 6. MinIO / S3 StateStore 憑證（使用 S3 StateStore 時必填）
kubectl -n dse create secret generic dse-s3-secret \
  --from-literal=access_key="<MINIO_ACCESS_KEY>" \
  --from-literal=secret_key="<MINIO_SECRET_KEY>"
```

若公司內部 Registry 需要認證，請一併建立 `imagePullSecrets`（例如 `regcred-corp`）。

---

## 3. 協調模式一：PostgreSQL 模式（預設推薦）

適用已備有高可用 PostgreSQL（如 Patroni HA）的環境。`ConfigStore`、`LeaseStore`、`WorkQueue`、`TriggerDedup`、`StateStore` 與審計紀錄皆落於 PostgreSQL，Pod 間無主從單點。

參考範例：[values-pg.example.yaml](../deploy/helm/dse/values-pg.example.yaml)

```yaml
image:
  repository: registry.corp.local/dse/doris-sync-engine
  tag: "0.1.0"
  pullPolicy: IfNotPresent

imagePullSecrets:
  - name: regcred-corp

coordination:
  mode: pg

stateStore:
  mode: pg

secrets:
  postgres:
    existingSecret: dse-postgres-secret
    urlKey: pg_url
  session:
    existingSecret: dse-session-secret
    key: session_secret
  oracle:
    enabled: true
    existingSecret: dse-oracle-secret
  doris:
    enabled: true
    existingSecret: dse-doris-secret

server:
  replicas: 2
  pdb:
    enabled: true
    minAvailable: 1

worker:
  replicas: 4
  terminationGracePeriodSeconds: 120
  pdb:
    enabled: true
    minAvailable: 2
```

安裝指令：

```sh
helm upgrade --install dse ./dist/dse-0.1.0.tgz \
  -n dse \
  -f values-pg.yaml
```

---

## 4. 協調模式二：K8s Lease 模式與 MinIO S3 StateStore

適用無獨立 PostgreSQL、以 Kubernetes `coordination.k8s.io/v1 Lease` 進行選主與 Leader-Memory 協調的部署模式。在此模式下，Chart 會自動建立：

- `Lease`（名稱由 `coordination.k8s.leaseName` 指定）
- `Role` 與 `RoleBinding`（權限嚴格限縮於同一 namespace 內的 `coordination.k8s.io` `leases`）
- `NetworkPolicy`（將內部 RPC port `18081` 嚴格限制僅允許同一 release 的 `dse` pods 連線）
- 每個 Pod 透過 Downward API 綁定 `$(POD_IP):18081`（不使用 `0.0.0.0`），並強制攜帶 `dse-rpc-secret` Bearer Token 與 `x-dse-leader-term` 防舊任期請求與回應。

### 4.1 MinIO 設定要點（S3 `StateStore`）

1. 在公司內部 MinIO 預先建立專屬 bucket（預設 `dse-state`），並設定專用 IAM user 僅授予該 bucket 的 `s3:ListBucket`、`s3:GetObject`、`s3:PutObject`、`s3:DeleteObject` 權限。
2. `dse-state-s3` 採用 append-only checkpoint 命名格式 `checkpoints/{table}/{token:020}-{seq:020}.json`，仰賴物件清單強一致性（MinIO 預設符合），並可透過 `S3StateStore::gc` 保留最近 N 份快照。
3. 企業內網 MinIO 多使用 path-style URL，請將 `secrets.s3.pathStyle` 維持為 `true`，並將 `secrets.s3.endpoint` 指向內部 HTTPS/HTTP 端點（若為自簽憑證，請透過信任憑證掛載至容器 CA 路徑）。

參考範例：[values-k8s-minio.example.yaml](../deploy/helm/dse/values-k8s-minio.example.yaml)

```yaml
image:
  repository: registry.corp.local/dse/doris-sync-engine
  tag: "0.1.0"

imagePullSecrets:
  - name: regcred-corp

coordination:
  mode: k8s
  k8s:
    leaseName: dse-leader
    leaseDurationSeconds: 15
    renewDeadlineSeconds: 10
    retryPeriodSeconds: 2
    rpcPort: 18081
    rpcSecret:
      existingSecret: dse-rpc-secret
      key: token
    networkPolicy:
      enabled: true

stateStore:
  mode: s3

secrets:
  session:
    existingSecret: dse-session-secret
    key: session_secret
  oracle:
    enabled: true
    existingSecret: dse-oracle-secret
  doris:
    enabled: true
    existingSecret: dse-doris-secret
  s3:
    enabled: true
    endpoint: http://minio.storage.svc.cluster.local:9000
    bucket: dse-state
    region: us-east-1
    pathStyle: true
    existingSecret: dse-s3-secret
    accessKeyKey: access_key
    secretKeyKey: secret_key
```

安裝指令：

```sh
helm upgrade --install dse ./dist/dse-0.1.0.tgz \
  -n dse \
  -f values-k8s-minio.yaml
```

---

## 5. Prometheus `/metrics` 與 KEDA 自動擴縮

### 5.1 `dse-server` `/metrics` 端點

`dse-server` 內建 Prometheus text exposition 0.0.4 格式的 `/metrics` 端點（Pod 已附帶 `prometheus.io/scrape: "true"`、`prometheus.io/port: "8080"`、`prometheus.io/path: "/metrics"` annotations），主要業務指標如下：

| 指標名稱 | 類型 | 標籤 | 說明 |
|---|---|---|---|
| `dse_work_queue_depth` | gauge | `state="pending\|leased"` | 全叢集 `WorkQueue` 待處理與處理中 split 數量 |
| `dse_work_queue_backlog` | gauge | 無 | 待處理 split 總數（等同 `pending`，供告警與 KEDA 使用） |
| `dse_table_queue_depth` | gauge | `table`, `state` | 單表待處理與處理中 split 數量 |
| `dse_table_lag_seconds` | gauge | `table` | 單表最新 checkpoint 記錄的同步延遲秒數 |
| `dse_table_holes` | gauge | `table` | 單表目前尚未補齊的 CDC 缺號數 |
| `dse_table_suspect_holes` | gauge | `table` | 單表逾時疑似遺漏的 CDC 缺號數 |
| `dse_http_requests_total` | counter | `method`, `path`, `status` | Console / API HTTP 請求計數 |
| `dse_audit_entries_total` | counter | 無 | Append-only 稽核紀錄總數 |

### 5.2 啟用 KEDA `ScaledObject`

確認叢集已離線安裝 KEDA Operator 與 Prometheus 後，於 values 啟用 `keda`：

```yaml
keda:
  enabled: true
  pollingInterval: 15
  cooldownPeriod: 120
  minReplicaCount: 2
  maxReplicaCount: 20
  prometheusServerAddress: http://prometheus-operated.monitoring.svc.cluster.local:9090
  backlogThreshold: "10"
  activationThreshold: "1"
```

啟用 `keda.enabled=true` 時，`worker` `Deployment` 不再寫死 `spec.replicas`，改由 `ScaledObject` 依據 `sum(dse_work_queue_depth{namespace="dse",state="pending"})` 動態擴縮 Worker 副本數；同時 `worker.terminationGracePeriodSeconds: 120` 確保縮容時正在執行的批次可安全完成後再釋放租約。

---

## 6. 離線驗證與安全檢核

在推送或套用任何環境變更前，請先在本機執行 Helm 靜態驗證腳本（不連線任何叢集、不執行 `helm install`）：

```sh
./scripts/helm-check.sh
```

腳本會依序執行：

1. `helm lint`（驗證 `pg` 模式、`k8s` + MinIO 模式與 `KEDA` 模式）
2. `helm template` 產生三種模式完整 YAML 清單
3. 自動檢查安全與架構不變量：
   - 嚴禁產生任何 inline `Secret` 物件或明文敏感環境變數
   - 所有 `Deployment` 強制啟用 `runAsNonRoot: true`、`readOnlyRootFilesystem: true`、`allowPrivilegeEscalation: false`、`capabilities.drop: [ALL]`、`seccompProfile.type: RuntimeDefault`
   - 具備 `ServiceAccount`、三種健康探針（liveness / readiness / startup）、`resources`、`PodDisruptionBudget` 與 `topologySpreadConstraints`
   - `k8s` 模式確實產出 `Lease`、僅限 `leases` 的 `Role` / `RoleBinding`，以及限制 RPC port 僅供 `dse` pods 存取的 `NetworkPolicy`
   - `keda.enabled=true` 確實產出以 `dse_work_queue_depth` 為觸發條件的 `ScaledObject`
