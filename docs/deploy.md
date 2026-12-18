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
| `dse_http_requests_total` | counter | `method`, `path`, `status` | Console / API HTTP 請求計數；`path` 是路由樣板（例如 `/api/v1/tables/{name}`），沒有對應路由的請求一律記為 `<unmatched>` |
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

### 6.1 Console 與 API 的安全設定

- **核可期限**：雙人覆核申請在 `DSE_APPROVAL_TTL_DAYS`（或 `--approval-ttl-days`，預設 7 天）內沒有被核准，就不能再核准：嘗試核准時狀態會變成 `expired`，需要重新送審。
- **雙人規則**：申請人與核准人用正規化後的帳號比對（去掉前後空白、不分大小寫），所以 `alice` 與 `Alice` 視為同一人。注意：API token 只能由管理員產生，產生者會看到明文，所以管理員可以用替別人產生的 token 代替對方送審或核准；需要嚴格雙人分離時，請讓核准一律在 console 進行，並檢查稽核中 `token.create` 的產生者。
- **核准失敗會退回**：核准後若工作無法寫進佇列，申請會退回 `pending`（稽核記錄 `failed:enqueue:rolled_back_to_pending`），排除問題後可以再核准一次。
- **Replay 的起點**：送審與核准時都會比對 purge guard；沒有起點的 Replay 在做過 purge 之後一律拒絕，`from_time`（RFC 3339 字串）或 `from_serial`（非負整數）格式不對時直接拒絕，不會當成沒給。
- **`/api/v1/jobs`**：一次最多回傳 `limit` 筆（預設 500，上限 5000；`limit=0` 回 400），回應的 `truncated` 表示清單被截斷。
- **快取**：除了 `/static/*`，所有回應都帶 `Cache-Control: no-store`。

---

## 7. 效能與併發調校（環境變數）

以下預設值取自 `crates/dse-worker/src/config.rs` 與 `crates/dse-worker/src/main.rs`。數值小於 1 時一律當作 1。`DSE_PIPELINE_*` 只有在設定了 Doris pipeline（`DSE_DORIS_MYSQL_HOST`）時才會讀取。

| 環境變數 | 預設 | 作用 | 調整方向 |
|---|---|---|---|
| `DSE_PIPELINE_POLL_INTERVAL_MS` | 未設定時沿用 `DSE_WORKER_POLL_INTERVAL_MS`（預設 200 ms） | CDC 串流沒有新資料時，兩次輪詢之間的間隔 | 調大可降低 Oracle 與 PG 負載，延遲會跟著增加 |
| `DSE_PIPELINE_CONTROL_POLL_MS` | 200 ms | 串流擁有者多久讀一次該表的控制紀錄（暫停、DataInit、SwitchSource 等排隊操作） | 表很多時調大可降低 PG 讀取（`control_read`），操作開始執行會慢一點 |
| `DSE_PIPELINE_CHECKPOINT_INTERVAL_SECS` | 1 秒與 worker 租約 TTL 一半取小者（TTL 預設 15 s，所以是 1 s） | checkpoint 寫回 StateStore 的間隔 | 調大可降低 PG 寫入（`checkpoint_write`），重啟後要重讀的範圍會變大（log 允許重複，不會掉資料） |
| `DSE_PIPELINE_MAX_WAIT_MS` | 250 ms | 一次 CDC 輪詢最多累積多久才寫進 log | 調大批次較大、Doris 交易較少，延遲增加 |
| `DSE_WORKER_ORACLE_CONCURRENCY_LIMIT` | 8 | 每個 worker 同時進行的 Oracle 讀取數；拿不到名額的等待計入 `dse_stage_seconds{stage="oracle_permit_wait"}` | `oracle_permit_wait` 偏高時調大，前提是 Oracle 撐得住 |
| `DSE_WORKER_DORIS_CONCURRENCY_LIMIT` | 8 | 每個 worker 同時寫 Doris（Stream Load、套用）的數量 | Doris BE 負載低、`stream_load` 正常而寫入排隊時調大；BE 記憶體吃緊時調小 |
| `DSE_PG_MAX_CONNECTIONS` | 10 | worker 協調用 PG 連線池大小（StateStore 用 PG 時另開一個池，至少 4 條） | 出現取不到連線、`StaleToken` 或 `control_read` 變慢時調大；注意 PG 的 `max_connections` 要大於所有 worker 的總和 |

### 7.1 worker 的 `/metrics`

worker 的 `/metrics`（預設 `127.0.0.1:8081`，與 `/healthz`、`/readyz` 同一個位址）除了工作指標，還輸出各階段耗時直方圖 `dse_stage_seconds{stage}`，stage 有 `oracle_permit_wait`、`oracle_read`、`doris_gate_wait`、`stream_load`、`commit_2pc`、`wait_visible`、`apply_sql`、`checkpoint_write`、`control_read`。各階段的意義與 300 表基準值見 `docs/design.md` 13.3 與 `docs/runbook.md` 1.4。調整上表的參數前後，比較這些階段的平均值，比只看端到端延遲更容易找到瓶頸。

### 7.2 寫入閘門與協調層

寫入閘門的名額存在協調層的 `ConcurrencyLimiter`（pg 模式就是 PG），持有期間每 TTL/3 續約一次。協調層長時間連不上時續約會失敗，正在寫的批次會以 `StaleToken` 結束（CDC 套用不送出、兩階段 Stream Load 在 commit 前 abort），恢復後下一輪自動重試，不需要人工處理。pg 模式下，PG 的延遲與連線數要預留給這些續約。
