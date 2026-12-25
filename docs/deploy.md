# 離線企業叢集部署指南（Docker / Helm / KEDA / MinIO）

本文件說明如何在無對外網路（air-gapped）的公司 Kubernetes 叢集中，建置並部署 `data-sync-engine`（包含 `dse-server`、`dse-worker` 與 `dse` CLI）。支援兩種協調模式（`pg` 與 `k8s`）、MinIO S3 `StateStore`，以及選配的 KEDA 自動擴縮。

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

### 1.2 建置並推送 `data-sync-engine` 映像

`ORACLE_IC_SHA256` 為必填參數，未替換預設 placeholder 時建置會直接中止：

```sh
docker build \
  -f deploy/docker/Dockerfile \
  --build-arg RUST_IMAGE=registry.corp.local/mirror/rust:1.95.0-bookworm \
  --build-arg DEBIAN_IMAGE=registry.corp.local/mirror/debian:12.10-slim \
  --build-arg ORACLE_IC_URL=https://mirror.corp.local/oracle/instantclient-basiclite-linux.x64-23.6.0.24.10.zip \
  --build-arg ORACLE_IC_SHA256=<請填入驗證過的64碼SHA256> \
  -t registry.corp.local/dse/data-sync-engine:0.1.0 \
  .

docker push registry.corp.local/dse/data-sync-engine:0.1.0
```

若需要離線 tar 檔搬運，可使用 `docker save` / `ctr images import`：

```sh
docker save registry.corp.local/dse/data-sync-engine:0.1.0 -o dse-0.1.0.tar
```

### 1.3 打包離線 Helm Chart

```sh
helm package deploy/helm/dse -d ./dist
# 產出 dist/dse-0.1.0.tgz，與映像 tar 一併搬移至內網即可離線安裝
```

### 1.4 單檔離線安裝包（self-extracting bundle）

在可連網、且 Cargo registry 快取完整的機器上（先 `cargo fetch`）產生一個自解壓的 `.sh`：

```sh
scripts/make-offline-bundle.sh --ref v0.1.0 --out dist                      # 不含映像
scripts/make-offline-bundle.sh --ref v0.1.0 --out dist --with-images reg/dse:0.1.0,reg/oracle-ic:19   # 選配：docker save 本機已有的映像
# 輸出 dist/dse-bundle-v0.1.0.sh，並印出 payload 與整檔的 sha256
```

- 內容：該 git ref 的原始碼（`git archive`，只含已追蹤檔案，不含 `.git`、`target`、`dev/.env`、任何 secret；建置時若發現 `.env`、`*.pem`、`*.key`、`credentials*` 會直接失敗）、`cargo vendor` 的 crates 與 `source/.cargo/config.toml`（建置時使用 `--offline --locked`，用 `CARGO_HOME` 或 repo 內的 `.cargo-home` 快取；`--no-vendor` 可略過）、打包好的 Helm chart（有 `helm` 用 `helm package`，否則放 chart 目錄）、`INSTALL.txt` 與 `MANIFEST.sha256`。
- 預設不抓取任何東西；只有加 `--with-images` 才會對**本機已存在**的映像執行 `docker save`（不存在就失敗，不會 pull）。
- 內網解開：`sh dse-bundle-v0.1.0.sh --target /opt/dse`。解開前會驗證內嵌的 payload sha256（不符就中止、什麼都不解開）；目標目錄必須不存在或為空，否則拒絕；只解壓縮檔案，不會執行 payload 內的任何程式。`--verify-only` 只驗證。把印出的 sha256 另外用安全管道傳給內網端比對。
- 測試：`scripts/tests/test_offline_bundle.py`（以小型暫存 repo 建包，約十幾秒，`scripts/check.sh` 會執行；`DSE_BUNDLE_TEST_HEAD=1` 另測真實 HEAD）。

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
  repository: registry.corp.local/dse/data-sync-engine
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

## 4. 協調模式二：K8s Lease 模式（預設 meta 與 StateStore 用 Doris）

適用無獨立 PostgreSQL、以 Kubernetes `coordination.k8s.io/v1 Lease` 進行選主與 Leader-Memory 協調的部署模式。

**寫入一律經過 leader**：`metaStore`（設定、帳號、API token、雙人覆核、登入 session）與 `auditStore` 的每一筆寫入，不論來自哪個 worker 或哪個 server replica，都經內部 RPC 交給目前的 leader 執行；讀取在各 pod 本地進行。leader 是唯一的寫入者，所以 Doris（沒有 row lock）與不支援條件寫入的 S3 也安全，`server.replicas` 可以大於 1 做高可用。server 在此模式是只當 client 的節點：不參選、不監聽對外的 RPC port，從 Lease 找到 leader 後轉送。leader 換手的幾秒內寫入會收到 busy（HTTP 503），重試即可；不會有兩個寫入者。

- `metaStore.mode` 預設 `doris`（存在 `stateStore.doris.metaDb`）；也可以選 `pg`（需要 `secrets.postgres`，PG 只當存放處，不負責協調）或 `s3`。`stateStore.mode` 可選 `doris`、`pg`、`s3`，各自獨立。
- `stateStore.mode=doris` 一律設定 `DSE_DORIS_PASSWORD_SECRET_REF=env-allow-empty:DSE_DORIS_PASSWORD`：Doris 帳號沒有密碼時，Secret 裡放空字串即可。`env:` 開頭的參照仍然拒絕空值；`env-allow-empty:` 只接受空字串，變數沒設定一樣報錯。

在此模式下，Chart 會自動建立：

- `Lease`（名稱由 `coordination.k8s.leaseName` 指定）
- `Role` 與 `RoleBinding`（權限嚴格限縮於同一 namespace 內的 `coordination.k8s.io` `leases`）
- `NetworkPolicy`（將內部 RPC port `18081` 嚴格限制僅允許同一 release 的 `dse` pods 連線）
- 每個 Pod 透過 Downward API 綁定 `$(POD_IP):18081`（不使用 `0.0.0.0`），並強制攜帶 `dse-rpc-secret` Bearer Token 與 `x-dse-leader-term` 防舊任期請求與回應。

### 4.1 MinIO 設定要點（S3 `StateStore` / `metaStore`）

1. 在公司內部 MinIO 預先建立專屬 bucket（預設 `dse-state`），並設定專用 IAM user 僅授予該 bucket 的 `s3:ListBucket`、`s3:GetObject`、`s3:PutObject`、`s3:DeleteObject` 權限。
2. `dse-state-s3` 採用 append-only checkpoint 命名格式 `checkpoints/{table}/{token:020}-{seq:020}.json`，仰賴物件清單強一致性（MinIO 預設符合），並可透過 `S3StateStore::gc` 保留最近 N 份快照。
3. 企業內網 MinIO 多使用 path-style URL，請將 `secrets.s3.pathStyle` 維持為 `true`，並將 `secrets.s3.endpoint` 指向內部 HTTPS/HTTP 端點（若為自簽憑證，請透過信任憑證掛載至容器 CA 路徑）。

4. 保留：每次寫入 checkpoint 成功後，worker 會刪掉最舊的物件，每張表最多保留 11 份（預設保留 10 份，加上剛寫入的 1 份）。
5. **`metaStore.mode=s3` 需要條件寫入**：S3 metaStore 用 `If-None-Match: *` 建立、`If-Match` 取代來防止兩個寫入者互相覆蓋，物件放在 `metaStore.s3.prefix`（預設 `dse-meta/`）之下。有些 S3 相容儲存（較舊的 Ceph RGW、部分 NAS 內建的 S3）不支援，請先用 `scripts/s3-cas-check.sh` 檢查。不支援時（或接受標頭卻不照做時）把 `metaStore.s3.conditionalWrites` 設為 `false`（環境變數 `DSE_S3_META_CONDITIONAL_WRITES=false`）：k8s 模式下寫入本來就經 leader；pg 協調模式下每筆寫入先取得 PG 的短期鎖（見 4.2）。兩種情況都可以多個 replica。

**`dse-server` 也讀同一個 StateStore**：Console 的 checkpoint 畫面，以及 Replay、Purge 的防護檢查，都從 worker 使用的 StateStore 讀取。server 讀取的環境變數與 worker 相同：`DSE_STATE_STORE_MODE`（未設定時沿用 `DSE_STORE_MODE`）；`doris` 用 `DSE_DORIS_MYSQL_HOST`、`DSE_DORIS_MYSQL_PORT`、`DSE_DORIS_USER`、`DSE_DORIS_PASSWORD_SECRET_REF`、`DSE_DORIS_META_DB`；`s3` 用 `DSE_S3_ENDPOINT`、`DSE_S3_BUCKET`、`DSE_S3_REGION`、`DSE_S3_PATH_STYLE`、`DSE_S3_ACCESS_KEY_SECRET_REF`、`DSE_S3_SECRET_KEY_SECRET_REF`。secret 參照支援 `env:` 與 `file:`。StateStore 連不上時，server 仍會啟動；但需要 checkpoint 的 Replay 或 Purge 會被拒絕，錯誤訊息寫明是 StateStore 讀不到。任何角色用 `pg` 時都需要 `DSE_PG_URL`，不論協調模式。Chart 會把 `stateStore` 的設定同時給 server 與 worker；`stateStore.mode=doris` 時兩者都從 `secrets.doris` 讀密碼，並使用 `stateStore.doris.metaDb`（預設 `dse_meta`）。

### 4.2 各存放處的選擇與 Chart 的檢查

`coordination.mode`（`pg` | `k8s`）、`metaStore.mode`、`auditStore.mode`、`stateStore.mode`（各為 `pg` | `doris` | `s3`）各自選擇。`metaStore.mode` 留空時，pg 協調用 `pg`，k8s 協調用 `doris`；`auditStore.mode` 留空時跟 `metaStore.mode` 相同。Chart 依各角色實際用到的後端，把 `DSE_PG_URL`（`secrets.postgres`）、Doris 連線（`secrets.doris`）與 S3 設定（`secrets.s3`）同時給 server 與 worker，並設定 `DSE_META_STORE_MODE`、`DSE_AUDIT_STORE_MODE`、`DSE_S3_META_PREFIX`、`DSE_S3_META_CONDITIONAL_WRITES`。

**單一寫入者的 meta 後端**（Doris，以及不支援條件寫入的 S3）本身無法在多個寫入者之間仲裁。兩種協調模式各自保證一次只有一個寫入：

- k8s：所有 meta 與稽核寫入經 leader 執行（見第 4 節）。
- pg：沒有 leader，改用 PG 當鎖服務。server 與 worker 的每一筆寫入（設定、session、API token、雙人覆核、稽核）先取得 `ConcurrencyLimiter` 範圍 `meta:write` 唯一的名額（PG 租約，TTL 10 秒），再做「讀取、檢查、寫入」，然後釋放。等不到名額 5 秒就回 busy（HTTP 503）；PG 連不上時拒絕寫入，不會在沒有鎖的情況下寫；寫入超過 TTL 的 80% 會被中止並回 busy，避免名額過期後還在寫。讀取不加鎖。每筆寫入多一次 PG 來回，meta 寫入量低，影響不大。

因此 `server.replicas`、`worker.replicas` 與 KEDA 在所有支援的組合下都不受限制。

Chart 會在 render 時拒絕無法運作的組合，並說明原因：

- `sqlite` 或 `local`（任何角色，或 `coordination.mode=local`）：只適合單機，server 與 worker 在不同 pod，無法共用一個 SQLite 檔或行程記憶體。
- 用到 `pg` 卻沒有 `secrets.postgres.existingSecret`；用到 `doris` 卻沒有啟用 `secrets.doris`；用到 `s3` 卻缺少 `secrets.s3.existingSecret`、`endpoint` 或 `bucket`。

k8s+pg（PG 只當存放處）與 k8s+s3 都可以使用。`scripts/helm-check.sh` 會逐一檢查上述正反兩面的情況。

參考範例：[values-k8s-doris.example.yaml](../deploy/helm/dse/values-k8s-doris.example.yaml)

```yaml
image:
  repository: registry.corp.local/dse/data-sync-engine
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
  mode: doris
  doris:
    host: doris-fe.doris.svc.cluster.local
    port: "9030"
    user: dse
    metaDb: dse_meta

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
```

安裝指令：

```sh
helm upgrade --install dse ./dist/dse-0.1.0.tgz \
  -n dse \
  -f values-k8s-doris.yaml
```

---

### 4.3 單機 SQLite（不用 Helm）

同一台主機各啟動一個 server 和 worker，兩個行程都設定下列環境變數。先建立目錄，並授權兩個行程讀寫該目錄及 WAL 輔助檔。

```sh
export DSE_COORD_MODE=local
export DSE_SQLITE_PATH=/var/lib/dse/dse.sqlite
```

協調、設定、稽核與 checkpoint 預設共用這個 SQLite 檔。可明確指定 `DSE_META_STORE_MODE=sqlite`、`DSE_AUDIT_STORE_MODE=sqlite`、`DSE_STATE_STORE_MODE=sqlite`。請使用本機磁碟和相同的絕對路徑，禁止使用網路檔案系統或多副本。未指定路徑時，預設使用行程內記憶體，僅供開發與測試，兩個行程無法互相看到資料。驗證方式見[儲存矩陣](bench/matrix-2026-12-20.md)。

### 4.4 S3 選主（Docker 或實體機）

部分 S3 相容儲存（舊版 Ceph RGW、部分 NAS）會忽略條件寫入。部署前請用測試 bucket 執行 `scripts/s3-cas-check.sh`，確認重複建立與過期 ETag 被拒絕，同版本競爭只有一個成功。每個 server 和 worker 啟動時也會用隨機物件各做一次 20 路建立和更新競爭，並檢查內容。兩種條件都不可靠時啟動失敗，請改用 PG 或 K8s 協調，仍可選用 S3 儲存資料。

在每個行程設定 `DSE_COORD_MODE=s3`、相同的 `DSE_S3_ENDPOINT`、`DSE_S3_BUCKET`、`DSE_S3_REGION` 和專屬的 `DSE_S3_META_PREFIX`（預設 `dse-meta/`）。用 secret 注入 `DSE_S3_ACCESS_KEY`、`DSE_S3_SECRET_KEY` 和所有節點共用的 `DSE_K8S_RPC_SECRET`。RPC 沿用 K8s 模式的變數名稱，無須 Kubernetes API。每個 worker 設定唯一的 `DSE_WORKER_ID`、`DSE_K8S_RPC_BIND`（如 `10.0.0.5:18081`）及其他節點可連到的 `DSE_K8S_RPC_ADVERTISE_ADDR`（如 `http://10.0.0.5:18081`）。限可信任的節點存取內網 RPC 和選主物件，使用同步時鐘。meta、audit、state 預設為 S3，也可分別選 PG、Doris 或 S3。各部署請使用獨立 bucket，因為表 checkpoint 不使用 meta 前綴。

選主在 meta 前綴下的 `coordination/`，需有讀、寫及刪除測試物件的權限。首次啟動優先使用 `If-Match` 更新 `leader.json`。只有更新條件可靠、無法原子建立時，請在所有節點尚未啟動且前綴全新時預先建立內容為 JSON `null` 的 `leader.json`。只有 `If-None-Match: *` 可靠時，每次換任、續約和卸任均建立一個不可變的後繼物件，續約和接手競爭同一序號。模式在首次建立時固定。若端點不再支援既有模式，節點拒絕啟動。

僅能建立物件的模式要求 `terms/` 的 LIST 與 GET 都有強一致性，並允許列出與刪除舊物件。節點用 LIST 找出最大序號，再讀取該物件，不依賴從第一筆開始的連續紀錄。寫入後也會核對最大序號，避免延遲的舊請求重建已刪除的物件而誤認選主成功。正常情況累積到第 33 筆時保留最新 16 筆。清理中斷不會刪到最新紀錄，重啟或下次寫入會重新檢查。刪除失敗時會記錄警告，請檢查權限。啟用版本控制的儲存桶仍可能保留舊版本。

**從未清理歷史的舊版升級時，請先停用所有舊版節點，再啟動新版。** 舊版從第一筆開始尋找，清理後不得混用或回退至舊版。禁止手動清除、覆蓋或套用到期政策到選主物件，否則任期可能倒退。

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
| `dse_http_login_failures_total` | counter | 無 | Console / API 登入失敗總次數 |
| `dse_approvals_emergency_total` | counter | 無 | 緊急單人覆寫（Emergency Execute）總次數 |
| `dse_audit_append_failures_total` | counter | 無 | 稽核寫入失敗總次數（高風險操作會 fail-closed） |
| `dse_audit_entries_total` | counter | 無 | Append-only 稽核紀錄總數 |
| `dse_table_dst_fallback_risk_accepted` | gauge | `table` | 接受秋季 DST 回撥排序風險的時間擷取表標記（`1`） |
| `dse_table_tied_order_risk_accepted` | gauge | `table` | 接受低於微秒精度平手排序風險的時間擷取表標記（`1`） |

`/metrics` 不需要登入，所以佇列、各表 checkpoint 與稽核筆數等執行期數值最多每 15 秒重新掃描一次，期間的 scrape 都回傳快取的快照（同時到達的 scrape 只會觸發一次掃描）；`dse_http_requests_total` 等計數器則是即時值。Prometheus 的 `scrape_interval` 設為 15 秒以上即可。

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

啟用 `keda.enabled=true` 時，`worker` `Deployment` 不再寫死 `spec.replicas`，改由 `ScaledObject` 依據 `max(dse_work_queue_depth{namespace="dse",state="pending"})`（每個 `dse-server` 副本回報相同數值，切勿使用 `sum()`）動態擴縮 Worker 副本數；同時 `worker.terminationGracePeriodSeconds: 120` 確保縮容時正在執行的批次可安全完成後再釋放租約。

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
- **雙人規則**：申請人與核准人用正規化後的帳號比對（去掉前後空白、不分大小寫），所以 `alice` 與 `Alice` 視為同一人。
- **API token 只代表擁有者，高風險操作需要自己產生的 token**：token 一律以擁有者（`owner_user`）身分操作。送出需要雙人覆核的申請（`POST /api/v1/approvals`、`/api/v1/replay/submit`、`/api/v1/meta/tables/{name}/rename`）與核准申請（`POST /api/v1/approvals/{id}/approve`）時，token 必須是擁有者自己產生的（`created_by` 等於 `owner_user`），否則回 `403 delegated_token_forbidden`。管理員替別人產生的 token 其他操作照常可用；但它不能再產生 token（避免轉成「自己產生」的 token）。原因：產生者看得到明文，否則單一管理員可以自己送審、再用替核准人產生的 token 核准。
- **自助產生 token**（每個角色都可以，角色最高等於自己的帳號角色，預設等於帳號角色）：
  - CLI：`DSE_PASSWORD=... dse --server https://dse.example.com token create --username alice --name laptop`（或 `--password-file <檔案>`，或 `--password-env <變數名>`；`--role` 可選較低角色，`--expires-days` 設期限）。不需要 `DSE_TOKEN`。
  - Console：登入後到「API Token」頁面新增；非管理員只看得到、也只能撤銷自己的 token，管理員仍可替他人產生。
  - API：`POST /api/v1/tokens/self`，JSON `{"username","password","name","role"?,"expires_in_days"?}`。只接受帳號密碼（不接受 Bearer token），失敗次數與 console 登入共用同一個鎖定計數。
  - 稽核：`token.create` 的 `after.self_minted` 記錄是否為自己產生。仍要注意：管理員可以建立新帳號，所以請一併檢查稽核中的 `user.create`。
- **Cookie 的 `Secure` 屬性**：設定 `DSE_PUBLIC_URL`（使用者實際開啟的網址）為 `https://...` 時，所有 cookie 預設加上 `Secure`；也可以用 `DSE_COOKIE_SECURE=true|false` 明確指定（優先於 `DSE_PUBLIC_URL`）。經由 TLS ingress 對外服務時務必設定其中一項；未設定且綁定非 loopback 位址時，啟動會印出警告。Helm：`server.publicUrl` 直接指定 `DSE_PUBLIC_URL`；留空時若啟用 `server.ingress`（`host`，加上 `tls.enabled` 與既有的 TLS Secret `tls.secretName`），會自動設為 `https://<host>`（未啟用 TLS 時為 `http://<host>`）。`server.cookieSecure` 填 `"true"` 或 `"false"` 時設定 `DSE_COOKIE_SECURE`，留空則依公開網址判斷。
- **登入鎖定**：以「帳號 + 用戶端 IP」計算失敗次數（15 分鐘內 5 次失敗鎖定 15 分鐘），所以別人在自己的 IP 猜密碼不會把真正的使用者鎖在外面。IP 取自 TCP 連線位址，不採信 `X-Forwarded-For`；放在反向代理後面時，所有使用者共用代理的 IP，效果等同只依帳號鎖定。記錄最多 10,000 筆，滿了先丟掉過期的，再丟最舊的未鎖定紀錄。
- **核准清單分頁**：`GET /api/v1/approvals?limit=&before=` 由新到舊回傳（預設 100 筆，上限 1000；超出範圍回 400）；還有更舊的資料時，回應標頭 `x-dse-next-before` 是下一頁的 `before`。CLI：`dse approvals list --limit N --before ID`（還有下一頁時會在 stderr 提示）。Console 的核准頁每頁 50 筆，底部有「較舊的申請」連結。
- **Webhook 網址遮蔽**：viewer 與 approver（不能編輯通知管道的角色）在 `GET /api/v1/notifications` 與 console 通知頁只看得到 `scheme://host/<redacted>`；operator 與 admin 看得到完整網址。`/api/v1/config/export` 不含通知管道。
- **CLI 預設拒絕明文 http**：`--server` 為 `http://` 且主機不是 loopback（`localhost`、`127.0.0.0/8`、`::1`）時，`dse` 直接拒絕（exit 2），因為 token 或密碼會以明文傳送；確定要這樣做時加上 `--insecure`（會印出警告）。
- **命令列上的密鑰**：`--session-secret` 與 `--bootstrap-admin-password` 仍可使用，但會印出警告（其他本機使用者可從 `ps`、`/proc` 看到，shell history 也可能保留）；請改用 `DSE_SESSION_SECRET`、`DSE_BOOTSTRAP_ADMIN_PASSWORD`。
- **核准失敗會退回**：核准後若工作無法寫進佇列，申請會退回 `pending`（稽核記錄 `failed:enqueue:rolled_back_to_pending`），排除問題後可以再核准一次。
- **Replay 的起點**：送審與核准時都會比對 purge guard；沒有起點的 Replay 在做過 purge 之後一律拒絕，`from_time`（RFC 3339 字串）或 `from_serial`（非負整數）格式不對時直接拒絕，不會當成沒給。
- **`/api/v1/jobs`**：一次最多回傳 `limit` 筆（預設 500，上限 5000；`limit=0` 回 400），回應的 `truncated` 表示清單被截斷。
- **快取**：除了 `/static/*`，所有回應都帶 `Cache-Control: no-store`。

### 6.2 單一登入（OIDC，以 Keycloak 為例）

dse-server 支援 OpenID Connect 授權碼流程（PKCE `S256`）。Console 的登入頁會出現「使用單一登入（SSO）」按鈕；API 則用 ID token 換取 dse API token（見下方）。

**運作方式**
- 啟動時不連線；第一次登入時從 `<issuer>/.well-known/openid-configuration` 取得端點，文件中的 `issuer` 必須與設定完全相同。除了 loopback 位址，所有端點都必須是 `https://`。
- ID token 必須以 `RS256` 或 `ES256` 簽章，依 `kid` 從 JWKS 取公鑰驗證；遇到未知的 `kid` 會重新抓一次 JWKS（最多每 30 秒一次），所以 Keycloak 輪替金鑰不需重啟；快取超過 10 分鐘會重抓，已撤下的金鑰隨之失效。另外檢查 `iss`、`aud`（必須包含 client ID；有 `azp` 時必須等於 client ID）、`exp`／`nbf`（允許 60 秒時鐘誤差）與 `nonce`。
- 登入流程的 `state`、`nonce` 與 PKCE verifier 放在以 session 金鑰簽章、10 分鐘到期的 cookie（`dse_oidc`，只送往 `/auth/oidc`），所以任何一個 dse-server 副本都能完成回呼。
- **角色對應**：從 `roleClaim` 指定的 claim（例如 `groups`，或巢狀路徑 `realm_access.roles`）取值，依 `roleMap` 的順序找第一個符合的項目決定角色（viewer、operator、approver、admin）。**沒有任何對應就不能使用**：新身分不會建立帳號；既有帳號會被停用並登出所有 session，之後重新對應到角色時自動恢復。管理員在 dse 手動停用的 SSO 帳號不會因登入而恢復。
- **帳號（just-in-time）**：第一次登入時建立帳號，以 issuer + subject（`sub`）為唯一鍵；帳號名稱是顯示名稱加上身分雜湊（例如 `alice_smith-3fa2b1c4d5`），之後固定不變，即使使用者在 Keycloak 改名也不會變成另一個主體。雙人規則比對的就是這個帳號（正規化後），所以同一個 SSO 身分不能自己送審再自己核准。SSO 帳號沒有可用的密碼，角色在每次登入時依 claim 更新（在 dse 手動改的角色會在下次登入被覆蓋）。若同一個人另有本機帳號，那是另一個主體；需要嚴格雙人分離時請停用本機登入（`disableLocalLogin`），只保留緊急用的管理員帳號並監看稽核。
- **登出**：SSO 帳號登出時，除了刪除 dse session，也會導向 Keycloak 的 end-session 端點（帶 `client_id` 與 `post_logout_redirect_uri=<公開網址>/login`）。
- **稽核**：`auth.oidc.login`（`ok`，或 `denied:wrong_audience`、`denied:expired`、`denied:bad_nonce`、`denied:unknown_kid`、`denied:bad_signature`、`denied:wrong_issuer`、`denied:invalid_token`、`denied:bad_state`、`denied:code_exchange`、`denied:provider`、`denied:no_role`、`denied:disabled`）；第一次登入建立帳號記為 `user.create`（actor `oidc`），角色變更記為 `user.role`。

**Keycloak 設定**
1. 在 realm（例如 `corp`）建立 client：Client ID `dse-console`，Client authentication 開啟（confidential），Standard flow 開啟，其他 flow（Direct access grants、Implicit）關閉。
2. Valid redirect URIs：`https://dse.example.com/auth/oidc/callback`；Valid post logout redirect URIs：`https://dse.example.com/login`；Web origins 留空。
3. Advanced → Proof Key for Code Exchange Code Challenge Method：`S256`。
4. 建立群組（例如 `/dse-admins`、`/dse-approvers`、`/dse-operators`、`/dse-viewers`），在 client 的 dedicated scope 加上 **Group Membership** mapper：Token Claim Name `groups`、Full group path 開啟、Add to ID token 開啟。改用 realm role 時，`roleClaim` 設為 `realm_access.roles`。
5. 簽章演算法使用預設的 `RS256`（或 `ES256`）；不支援 `HS256`。
6. 把 client secret 存成 Kubernetes Secret（不要寫進 values）：

```sh
kubectl -n dse create secret generic dse-oidc-client --from-literal=client_secret='<Keycloak 產生的 secret>'
```

**Helm values**

```yaml
server:
  ingress:
    enabled: true
    host: dse.example.com
    tls:
      enabled: true
      secretName: dse-tls          # 既有的 TLS Secret
  oidc:
    enabled: true
    issuerUrl: https://sso.example.com/realms/corp
    clientId: dse-console
    clientSecret:
      existingSecret: dse-oidc-client   # 只能用 Secret 參照
      key: client_secret
    roleClaim: groups
    roleMap:                       # 依順序，第一個符合的生效
      - { value: /dse-admins, role: admin }
      - { value: /dse-approvers, role: approver }
      - { value: /dse-operators, role: operator }
      - { value: /dse-viewers, role: viewer }
    disableLocalLogin: false
```

Chart 會設定 `DSE_OIDC_ISSUER`、`DSE_OIDC_CLIENT_ID`、`DSE_OIDC_CLIENT_SECRET`（`secretKeyRef`）、`DSE_OIDC_SCOPES`、`DSE_OIDC_ROLE_CLAIM`、`DSE_OIDC_ROLE_MAP`（`值=角色,值=角色`）與 `DSE_OIDC_DISABLE_LOCAL_LOGIN`；啟用 OIDC 時必須有公開網址（`server.publicUrl` 或 `server.ingress.host`），否則 render 失敗。不用 Helm 時，client secret 也可以放在檔案並以 `DSE_OIDC_CLIENT_SECRET_FILE` 指定。

**停用本機登入**：`disableLocalLogin: true` 時，console 不再顯示帳號密碼表單，`POST /login` 與 `POST /api/v1/tokens/self` 的帳號密碼方式都回 403。請先確認至少一個 SSO 身分對應到 admin。

**API 與 CLI**：SSO 使用者可以在 console 的「API Token」頁面自行產生 token；或把 Keycloak 簽發給 `dse-console` 的 ID token（10 分鐘內簽發）換成 dse token：

```sh
dse --server https://dse.example.com token create --id-token-file ./id_token --name laptop
```

（對應 `POST /api/v1/tokens/self`，JSON `{"id_token": "...", "name": "..."}`。）換得的 token 由該 SSO 帳號自己產生，可以送審與核准。

---

### 6.3 DBA：在 V$SESSION、ASH 與 AWR 找到 DSE 的負載

DSE 的每個 Oracle session 都帶 OCI end-to-end 屬性（等同 `DBMS_APPLICATION_INFO`，但不增加任何往返或 SQL）：

| 欄位 | 值 |
|---|---|
| `MODULE` | 固定 `dse` |
| `ACTION` | job 種類：`cdc_stream`、`batch_incr`、`full`、`data_init`、`switch_source`、`replay`、`reconcile`、`dq`、`purge`、`rename_meta_columns`，以及 `enumerate`、`cdc_probe`、`default` |
| `CLIENT_IDENTIFIER`（ASH 為 `CLIENT_ID`） | worker id（`DSE_WORKER_ID`，K8s 上為 pod 名稱） |

常用查詢（以有權限讀 `V$`／`DBA_HIST_` 的 DBA 帳號執行）：

```sql
-- 目前的 DSE session
SELECT sid, serial#, action, client_identifier, sql_id, event
  FROM v$session WHERE module = 'dse';

-- 最近一小時依 job 種類與 worker 的 DB time（每個樣本約 1 秒）
SELECT action, client_id, COUNT(*) AS ash_seconds
  FROM v$active_session_history
 WHERE module = 'dse' AND sample_time > SYSTIMESTAMP - INTERVAL '1' HOUR
 GROUP BY action, client_id ORDER BY ash_seconds DESC;

-- AWR：DSE 最耗 buffer gets 的 SQL
SELECT st.sql_id, SUM(st.buffer_gets_delta) AS gets, SUM(st.executions_delta) AS execs
  FROM dba_hist_sqlstat st
 WHERE st.module = 'dse'
 GROUP BY st.sql_id ORDER BY gets DESC FETCH FIRST 20 ROWS ONLY;
```

`V$SQL`／`DBA_HIST_SQLSTAT` 的 `MODULE`／`ACTION` 是第一次 hard parse 該 SQL 的 session 的值，所以按 job 分攤時請用 ASH。也可以用 `DBMS_MONITOR.SERV_MOD_ACT_STAT_ENABLE` 針對 `MODULE = 'dse'` 收集累計統計，或用 Resource Manager 以 `MODULE_NAME = 'dse'` 把 DSE 歸到獨立的 consumer group。正式環境的 DSE 讀取帳號不需要額外權限；這些查詢由 DBA 帳號執行。

## 7. 效能與併發調校（環境變數）

以下預設值取自 `crates/dse-worker/src/config.rs` 與 `crates/dse-worker/src/main.rs`。驗證與夾限規則因變數而異：`DSE_PIPELINE_POLL_INTERVAL_MS`、`DSE_PIPELINE_CONTROL_POLL_MS`、`DSE_PIPELINE_CHECKPOINT_INTERVAL_SECS` 在數值小於 1 時夾限為 `1`；`DSE_WORKER_ORACLE_CONCURRENCY_LIMIT`、`DSE_WORKER_DORIS_CONCURRENCY_LIMIT`、`DSE_WORKER_DORIS_WRITE_CONCURRENCY_LIMIT`、`DSE_WORKER_DATAINIT_CONCURRENCY_LIMIT`、`DSE_PG_MAX_CONNECTIONS` 設為 `0` 會於啟動驗證失敗；`DSE_WORKER_POLL_INTERVAL_MS` 須 `>= 10`；`DSE_PIPELINE_MAX_WAIT_MS` 須在 `200..=60000` 範圍內。`DSE_PIPELINE_*` 只有在設定了 Doris pipeline（`DSE_DORIS_MYSQL_HOST`）時才會讀取。

| 環境變數 | 預設 | 作用 | 調整方向 |
|---|---|---|---|
| `DSE_PIPELINE_POLL_INTERVAL_MS` | 未設定時沿用 `DSE_WORKER_POLL_INTERVAL_MS`（預設 200 ms） | CDC 串流沒有新資料時，兩次輪詢之間的間隔 | 調大可降低 Oracle 與 PG 負載，延遲會跟著增加 |
| `DSE_PIPELINE_CONTROL_POLL_MS` | 200 ms | 串流擁有者多久讀一次該表的控制紀錄（暫停、DataInit、SwitchSource 等排隊操作） | 表很多時調大可降低 PG 讀取（`control_read`），操作開始執行會慢一點 |
| `DSE_PIPELINE_CHECKPOINT_INTERVAL_SECS` | 1 秒與 worker 租約 TTL 一半取小者（TTL 預設 15 s，所以是 1 s） | checkpoint 寫回 StateStore 的間隔 | 調大可降低 PG 寫入（`checkpoint_write`），重啟後要重讀的範圍會變大（log 允許重複，不會掉資料） |
| `DSE_PIPELINE_ADAPTIVE_FLUSH` | `true` | 每個 worker 依共用 Doris client 的可見性等待時間調整各表的小批次寫入間隔 | 等待時間移動平均超過 500 ms 時，取該平均值（上限 2 秒）與原設定中較大者。從上次批次開始計時，包含載入、提交及等待可見的時間。達到筆數或位元組門檻仍立即寫入。設為 `false` 可比較固定間隔，2PC 上限與租約續期不受影響。 |
| `DSE_PIPELINE_SNAPSHOT_GSS` | `true` | DataInit 快照與 Full 工作的 GSS（設計 7.2）：可細切的塊分段讀，空閒 reader 接手進行中大塊的未讀後半段 | 只用原本的快照 SQL 形狀，SQL 數最多 `(split 數 + 細切次數) × 8`。設為 `false` 時每塊一條 SQL、只保留大塊先發，可用來比較或排除問題。 |
| `DSE_PIPELINE_MAX_WAIT_MS` | 2000 ms（有效範圍 200～60000 ms） | CDC 小批次寫進 log 的全域等待上限；單表 `max_wait_ms` 可覆寫此值（優先順序：單表 > 全域 > 預設 2000 ms） | 調大批次較大、Doris 交易與版本數較少，延遲增加 |
| `DSE_WORKER_ORACLE_CONCURRENCY_LIMIT` | 8 | 每個 worker 同時進行的 Oracle 讀取數；拿不到名額的等待計入 `dse_stage_seconds{stage="oracle_permit_wait"}` | `oracle_permit_wait` 偏高時調大，前提是 Oracle 撐得住 |
| `DSE_WORKER_DORIS_CONCURRENCY_LIMIT` | 32 | 每個 worker 的共用 Doris client 分別以此限制 SQL 連線、HTTP 請求及進行中的 2PC（從載入到可見或失敗） | Doris BE 負載低、`stream_load` 正常而寫入排隊時調大；BE 記憶體吃緊時調小 |
| `DSE_PG_MAX_CONNECTIONS` | 32 | 每個 worker 的 PG 連線池上限。協調與狀態使用相同 URL secret ref 和 schema 時共用一池，另開的狀態池至少 4 條。 | 所有 worker 的各池上限總和，加上 server、CLI、監控及維運預留連線，須小於 PG 的 `max_connections`。例如 3 個 worker 各共用一池，預算為 3 × 32 = 96 條。 |

**Doris FE 連線預算**

同一帳號連到同一台 FE 時，請確保 `worker 數 × DSE_WORKER_DORIS_CONCURRENCY_LIMIT + 其他連線預算 < max_user_connections`。FE 每個使用者的上限預設為 100，可由管理員調整。用 `SHOW PROPERTY FOR '帳號'` 確認實際值。計算時請納入滾動升級期間同時存在的 worker、使用相同帳號的系統資料與 checkpoint 連線池，以及監控和維運連線。

多 BE 叢集可從每個 worker 32～64 條開始壓測，先確認 FE 預算足夠。例如 3 個 worker 各 32 條就占 96 條，若還需 10 條其他連線，應先調高 FE 上限或降低每個 worker 的上限。正式值請在公司環境以實際負載驗證。

### 7.1 worker 的 `/metrics`

worker 的 `/metrics`（預設 `127.0.0.1:8081`，與 `/healthz`、`/readyz` 同一個位址）輸出以下指標：

- **階段耗時**：`dse_stage_seconds{stage}` 直方圖（stage 有 `oracle_permit_wait`、`oracle_read`、`doris_gate_wait`、`stream_load`、`commit_2pc`、`wait_visible`、`apply_sql`、`checkpoint_write`、`control_read`）。各階段的意義與 300 表基準值見 `docs/design.md` 13.3 與 `docs/runbook.md` 1.4。調整上表的參數前後，比較這些階段的平均值，比只看端到端延遲更容易找到瓶頸。
- **Worker 執行期與工作**：`dse_worker_leases_held{worker}`、`dse_worker_jobs_running{worker}`、`dse_worker_heartbeat_age_seconds{worker}`、`dse_worker_splits_total{worker,outcome}`、`dse_worker_work_items_failed_total{worker}`、`dse_worker_lease_lost_total{worker}`、`dse_worker_shutdown_timeout_total{worker}`、`dse_batch_size_current{table}`、`dse_schedule_overlap_total{outcome}`、`dse_job_duration_seconds{kind}`（直方圖）、`dse_job_last_success_timestamp{kind,table}`。
- **Oracle 讀取與來源狀態**：`dse_source_up{source}`（`1`=up、`0`=down）、`dse_oracle_splits_total`、`dse_oracle_empty_splits_total`、`dse_oracle_rows_total`、`dse_oracle_max_checks_total`、`dse_oracle_max_unchanged_total`。
- **引擎運維、時間擷取、快照 GSS 與選主**：`dse_write_guard_lost_total`、`dse_stale_token_total{site}`、`dse_switch_hole_open_seconds{table}`、`dse_switch_hole_close_failures_total{table}`、`dse_dq_status{table,check}`、`dse_cdc_time_lag_seconds{table}`、`dse_cdc_time_unsettled_buckets{table}`、`dse_cdc_time_paused{table}`、`dse_cdc_time_seq_ties_total{table}`、`dse_aimd_backoff_total{table,reason}`、`dse_gss_subdivisions_total`、`dse_gss_steps_total`、`dse_gss_pieces_in_flight`、`dse_oom_paused{table}`、`dse_leader{mode}`、`dse_leader_term{mode}`、`dse_leader_snapshot_loading{mode}`。

### 7.2 寫入閘門與協調層

寫入閘門的名額存在協調層的 `ConcurrencyLimiter`（pg 模式就是 PG），持有期間每 TTL/3 續約一次。協調層長時間連不上時續約會失敗，正在寫的批次會以 `StaleToken` 結束（CDC 套用不送出、兩階段 Stream Load 在 commit 前 abort），恢復後下一輪自動重試，不需要人工處理。pg 模式下，PG 的延遲與連線數要預留給這些續約。


### 滾動升級順序與排程 `overlap_policy`

建議順序：**先升級 server，再升級 leader，最後升級其他 worker。**

- **K8s Lease 與 S3 選主**：leader 是由 worker 選出來的（server 不參選）。開始滾動更新前，先用 `kubectl get lease <coordination.k8s.leaseName> -o jsonpath='{.spec.holderIdentity}'` 找出目前的 leader pod，第一個換掉它，讓新版 pod 接手 leader，再更新其餘 worker。S3 選主的實體機部署也一樣，先重啟目前的 leader 節點。
- **leader 還是舊版時**，新版 worker 查不到工作狀態（舊 leader 沒有 `/internal/v1/work/state`，回傳不帶錯誤內容的 HTTP 404）。排程不會報錯，而是改用升級前的判斷：上一輪工作還在執行（leased）就略過這次觸發，否則照常入列。這段期間 `queue`、`cancel_old` 都按這個規則處理，不會記下排隊的觸發；每次這樣決定都會遞增 `dse_schedule_overlap_total{outcome="fallback"}`，並記一筆 warn log。leader 換成新版後，這個計數就不應該再增加。
- **舊版 worker 還在時**：舊版改寫排程進度（ConfigStore `schedule-progress:{名稱}`）時，會丟掉新版的 `last_fire` 和 `queued` 欄位。兩個欄位都是選填：沒有 `queued` 就當作沒有排隊的觸發（那次觸發就不會補跑）；沒有 `last_fire` 時，新版用 `through`（最後一次到期的觸發）找上一輪工作，所以重疊保護仍然有效。舊版 worker 自己不檢查重疊，所以全部升級完成前，由舊版 worker 入列的觸發仍可能和上一輪重疊。
- PostgreSQL 與 SQLite 協調沒有 leader，只受上一點影響；任何順序都可以。

### 7.3 其他環境變數參考

除上表與各章節已說明的核心變數外，以下列出 `dse-server`、`dse-worker` 與 `dse` CLI 支援的其餘正式環境變數：

| 群組 | 環境變數 | 說明（預設值） |
|---|---|---|
| **Server** | `DSE_BIND` | HTTP 監聽位址（`127.0.0.1:8080`） |
| | `DSE_BOOTSTRAP_ADMIN` | 首次啟動建立的管理員帳號（搭配 `DSE_BOOTSTRAP_ADMIN_PASSWORD`） |
| | `DSE_SESSION_PRUNE_INTERVAL_SECS` / `DSE_SESSION_PRUNE_BATCH_LIMIT` | 過期 session 清理間隔（`600` 秒）與單批上限（`1000`） |
| **PG / Secret** | `DSE_PG_SCHEMA` | PostgreSQL schema 名稱（未設時使用預設 schema） |
| | `DSE_PG_URL_SECRET_REF` | Worker 讀取 PG URL 的 SecretProvider 參照（`env:DSE_PG_URL`） |
| | `DSE_SECRETS_DIR` | 檔案型 secret 目錄（`file:` provider 根目錄） |
| **K8s / S3 協調** | `DSE_K8S_NAMESPACE` / `DSE_K8S_LEASE_NAME` | K8s Lease 命名空間（或 `POD_NAMESPACE`）與 Lease 名稱 |
| | `DSE_K8S_LEASE_DURATION_SECS` / `DSE_K8S_RENEW_DEADLINE_SECS` / `DSE_K8S_RETRY_PERIOD_SECS` | K8s 選主租約時間參數（須滿足 `0 < retry < renew < duration`） |
| | `DSE_K8S_RPC_SECRET_REF` | Leader 內部 RPC 共用密鑰的 SecretProvider 參照 |
| **Worker** | `DSE_WORKER_CONFIG` | Worker YAML 設定檔路徑 |
| | `DSE_WORKER_HOST` / `DSE_WORKER_HEALTH_BIND` | Worker 宣告主機位址（`127.0.0.1` 或 `POD_IP`）與健康檢查／`/metrics` 綁定位址（`127.0.0.1:8081`） |
| | `DSE_WORKER_SHUTDOWN_DEADLINE_SECS` | 優雅停機排空期限（`30` 秒） |
| | `DSE_WORKER_HEARTBEAT_INTERVAL_SECS` / `DSE_WORKER_HEARTBEAT_TTL_SECS` | Worker 心跳間隔（`5` 秒）與存活 TTL（`20` 秒） |
| | `DSE_WORKER_LEASE_TTL_SECS` / `DSE_WORKER_LEASE_RENEW_INTERVAL_SECS` | 工作／表租約 TTL（`15` 秒）與續約間隔（`5` 秒） |
| | `DSE_WORKER_READER_CONCURRENCY` | Worker 內並行 Reader 任務數 |
| | `DSE_WORKER_REBALANCE` / `DSE_WORKER_REBALANCE_COOLDOWN_SECS` | 是否啟用表負載重平衡（`true`）與冷卻秒數（`30` 秒） |
| **Doris** | `DSE_DORIS_BE_HOST` | 指定 Doris BE HTTP 主機（覆寫 FE 重導向） |
| | `DSE_DORIS_LOG_DB` / `DSE_DORIS_RAW_DB` / `DSE_DORIS_RAW_V_DB` | Doris `log` / `raw` / `raw_v` 資料庫名稱 |
| | `DSE_DORIS_REPLICATION_NUM` | 建表預設副本數 |
| | `DSE_DORIS_BUCKETS` / `DSE_DORIS_TABLE_BUCKETS` | 全域與逐表 Doris bucket 數設定 |
| | `DSE_DORIS_MAX_ARCHIVED_BACKUPS` | 單表保留的 DataInit／Full 歸檔備份上限 |
| **Pipeline** | `DSE_PIPELINE_MAX_POLL_SERIALS` | 單輪 CDC 尾端最多掃描的序號跨距 |
| | `DSE_PIPELINE_SWITCH_REWIND_SECS` / `DSE_PIPELINE_SWITCH_MAX_TXN_SECS` | SwitchSource 回捲秒數與最長交易秒數上限 |
| | `DSE_PIPELINE_RECONCILE_BUCKET_SIZE` | Serial Reconcile 預設分桶大小 |
| | `DSE_PIPELINE_AIMD_FLOOR_RETRIES` / `DSE_PIPELINE_AIMD_FLOOR_BACKOFF_SECS` | AIMD 達下限後的重試次數與退避秒數 |
| | `DSE_PIPELINE_OOM_COOLDOWN_SECS` / `DSE_PIPELINE_OOM_MAX_PAUSES` | OOM 自動恢復冷卻秒數（`600`）與最大自動暫停次數（`4`） |
| | `DSE_PIPELINE_SNAPSHOT_PLAN_TIMEOUT_SECS` | Oracle snapshot 切塊規劃查詢逾時（`120` 秒，須 `> 0`） |
| **CLI (`dse`)** | `DSE_SERVER` / `DSE_USERNAME` | CLI 預設 `--server` URL（`http://127.0.0.1:8080`）與 `token create --username` 帳號 |
- 降級（新版換回舊版）時，舊版會忽略這兩個欄位，不需要手動處理。

### CDC 與 Kubernetes 快照升級注意事項

CDC 將來源輪詢時間 `coverage_ms` 與 checkpoint 一起寫入，切換來源時仍會讀取舊版控制記錄的同一 epoch 進度。一般控制輪詢每個 worker 在 `control_poll` 期間共用一次版本查詢，強制讀取與操作認領直接查詢後端。

Kubernetes 模式在 metaStore 的 checkpoint 儲存區以保留鍵 `.dse-meta-leader-snapshot` 保存 leader 快照，使用選舉 term 作為 fencing token。S3 使用 `DSE_S3_META_PREFIX` 下的 `checkpoints/`。新鍵不存在時依序讀取舊 StateStore 的 `.dse-leader-snapshot`、舊 ConfigStore 的 `coord:leader_snapshot`。升級時請一起更新所有 worker，並保留原儲存處直到新任期成功寫入。切換 metaStore 時須一併搬移快照。
