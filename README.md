# CRD 转换兼容性预检 / Storage 版本迁移

升级 Kubernetes 备份策略 CRD 前，用真实 `ConversionReview` v1 请求探测已配置的
webhook：在有限回调次数内尽量多地确认哪些对象能直接转换，并把需要先改的旧策略
指出来。任何结论都必须有直接证据；拿不到证据的对象一律标为**待核实**。

切换 CRD 的 `storage: true` 标记后，本仓库还提供 **Storage 版本迁移**页面
（`/migration`）：按 UID 逐项把仍以旧版编码的对象经 Kubernetes API 条件写回当前
storage 版本，冲突或无成功回执的项留待续跑，全部原 UID 确认写入或删除后才从
`status.storedVersions` 移除旧版。

## 快速开始

```bash
docker compose up --build
# 转换预检：     http://localhost:8000
# Storage 迁移： http://localhost:8000/migration
```

`docker compose` 启动三个服务：

| 服务 | 端口 | 作用 |
| --- | --- | --- |
| `web` | 8000 | 预检页 + 迁移页（FastAPI） |
| `webhook` | 8080 | 样例 ConversionReview 转换 webhook |
| `kubeapi` | 8090 | 样例 Kubernetes API（CRD + 各命名空间 BackupPolicy，带乐观锁与演示故障） |

迁移状态写入共享卷 `cluster-data`（`/data/migration-state.json` 与样例集群快照），
重启 `web` 或 `kubeapi` 后可继续未完成的迁移。

页面默认填入 `samples/backup-policies.json`（含 2 个旧策略），目标 apiVersion
`backup.example.com/v2`，Webhook 由 `WEBHOOK_URL` 环境变量配置为
`http://webhook:8080/convert`。

本地不带 Docker 运行：

```bash
python3 -m pip install -r requirements-dev.txt
# 终端 1：样例 Kubernetes API（可选 KUBEAPI_SNAPSHOT_PATH 持久化样例集群）
KUBEAPI_SNAPSHOT_PATH=./data/sample-cluster.json \
  uvicorn sample_kubeapi.main:app --port 8090
# 终端 2：转换 webhook
uvicorn sample_webhook.main:app --port 8080
# 终端 3：网页
WEBHOOK_URL=http://127.0.0.1:8080/convert \
KUBEAPI_BASE_URL=http://127.0.0.1:8090 \
MIGRATION_STATE_PATH=./data/migration-state.json \
  uvicorn app.main:app --port 8000

python3 scripts/smoke.py http://127.0.0.1:8000           # 转换预检
python3 scripts/smoke_migration.py http://127.0.0.1:8000 # Storage 迁移
```

## 判定规则

| 阶段 | 行为 |
| --- | --- |
| 输入 | 粘贴 1～16 个 JSON（数组、单个对象或逐行对象均可）。每个对象必须有 `group/version` 形式的 `apiVersion`、`kind`、`metadata.name`；同一批中 `kind + namespace + name` 不能重复，否则无法逐项区分结论。 |
| 首批 | 把整批发成**一个** `ConversionReview` v1 请求，`desiredAPIVersion` 为目标版本。这次请求占 1 次额度。 |
| 回包校验 | 必须 UID 与请求一致、`apiVersion`/`kind` 正确、`convertedObjects` 数量等于请求数量、顺序与资源身份逐一对应、每个结果的 `apiVersion` 等于目标版本且 `kind/name/namespace/uid` 未漂移。不满足即**无效回包**，不采信。 |
| 整批通过 | 所有对象记为**可转换**。 |
| 整批被拒 | 在剩余预算内二分拆分复查。子分组被拒继续拆；子分组通过则其中的对象可转换。 |
| 单对象被拒 | 只有**单独发送且收到有效 Failure 回包**的对象才记为**不兼容**。 |
| 超时 / 非 200 / 非 JSON / 无效回包 | 受影响对象记为**待核实**，绝不据此判不兼容。 |
| 预算用尽 | 还没拿到证据的对象记为**待核实**，`budget_exhausted` 置真，页面显示“预算已用尽”。 |

页面展示首批 UID 与结论、逐项结论与原因、每次请求的记录（序号、范围、UID、
HTTP 状态、耗时、结果）以及**实发次数**（每次 HTTP 请求，含首次，都计 1 次；
没有重试，所以实发次数 = 占用的额度）。

### 为什么用“单对象被拒”作为唯一不兼容证据

Webhook 拒绝整批时可能只是因为其中一个对象，甚至可能是回包顺序错乱导致的误报。
先校验 UID、数量、顺序与身份，再对拒绝的分组二分缩小，最后只承认单对象请求的
明确拒绝，能避免把“回包不可靠”误判成“对象不兼容”。预算不足时宁可留着“待核实”。

## 本地样例 webhook

`sample_webhook/` 模拟备份策略 CRD 的转换服务（`backup.example.com/v1alpha1` →
`backup.example.com/v2`）：

- 仍带 `spec.retention.legacyDays`、`spec.storage.legacyVolume` 或
  `spec.legacyBackupPath` 的对象会被**整批明确拒绝**，消息里点名对象和字段。
- 演示用故障注解 `demo.platform.local/fault`：`reorder`（结果错序）、
  `wrong-uid`（UID 不匹配）、`bad-count`（少返回一个结果）、`slow`（延迟响应）。

样例文件：

| 文件 | 演示内容 |
| --- | --- |
| `samples/backup-policies.json` | 5 个对象，2 个旧策略被拒；充足预算下逐项定位 |
| `samples/healthy-batch.json` | 2 个对象全部可转换，1 次请求通过 |
| `samples/reorder-demo.json` | 回包错序 → 无效回包 → 全部待核实 |

页面上的三个“样例”按钮直接填入这些内容。

## Storage 版本迁移（旧存储版本清退）

平台组把 CRD 的 storage 标记从 `v1alpha1` 切到 `v2` 后，etcd 里旧对象仍按
`v1alpha1` 编码，`status.storedVersions` 仍同时列出两个版本。迁移页按下面的
口径把旧版清退，本轮的 CRD 名称、UID 与 storage 版本在代码中固定：

- CRD：`backuppolicies.backup.example.com`，UID
  `4f8c2a1e-7d3b-4e29-9f05-aa6f1b2c8d40`，storage 版本 `v2`，待清退 `v1alpha1`。

### 迁移口径

| 环节 | 行为 |
| --- | --- |
| 预检 | 读取 CRD，核对名称/UID/storage 版本；UID 不符、storage 不是 `v2` 或旧版已不在 `storedVersions` 时拒绝启动。 |
| 清单 | 逐命名空间列出旧版对象，以 **UID** 建立迁移清单（8 个对象、4 个命名空间），结果持久化到状态文件。 |
| 转换 | 每个对象单独发一个 `ConversionReview` v1 给 webhook，复用预检页的回包校验（UID、身份、目标版本）。 |
| 写回 | 以对象当前 `metadata.resourceVersion` 为前置条件做条件 PUT，写回 `backup.example.com/v2`；控制器并发修改不会被覆盖。 |
| 成功回执 | 只在回包 UID 一致、apiVersion 为 v2 且带**新的** resourceVersion 时记 `written`，并保存写回前后的 RV。 |
| 409 冲突 | 记 `conflict`，对象原样保留，留待下一轮重新 GET 后续跑。 |
| 超时 / 5xx / 非 JSON | 没有可信成功回执，记 `no_receipt`，留待下一轮续跑（绝不假定写入成功）。 |
| 同名重建 | 原 UID 记为 `deleted`，新 UID 的对象**不动**；对象被直接删除时同样记 `deleted`。 |
| 清退门禁 | 只有**全部原 UID** 都处于 `written` 或 `deleted` 时，才 PUT CRD status 把 `v1alpha1` 移出 `storedVersions`；样例 API 侧也有同样的兜底拒绝。 |
| 续跑 | 每轮结束都落盘；服务重启后再点“启动迁移”即续跑，已 `written` 的写回自动跳过，只处理未决项。 |

逐项状态（`written` / `conflict` / `no_receipt` / `deleted` /
`conversion_failed`）、每次尝试的 HTTP 状态与发送/接收 RV、门禁状态和过程说明
都显示在 `/migration` 页面，并通过 `GET /api/migration/state` 提供 JSON。

### 演示场景

样例集群（`samples/cluster/`）内置确定性故障，无需手工制造并发：

- `prod-data/nightly-db` 带注解 `demo.platform.local/migrate-conflict: "2"`：
  前两次 storage 版本写回返回 409 并抬升 RV（模拟控制器并发编辑），第三轮成功。
- `prod-tenant/tenant-logs` 带注解 `demo.platform.local/migrate-fail: "1"`：
  第一次写回返回 500（没有成功回执），第二轮成功。

因此完整演示需要 3 轮：第 1 轮后 6 项写回、1 冲突、1 无回执，旧版保留；
第 3 轮全部确认后 `storedVersions` 才变为 `["v2"]`。页面上的“演示操作”还可以
手动触发控制器编辑（抬 RV）和同名重建（换 UID）。

### 迁移 API

- `POST /api/migration/run`：执行一轮（首轮为全量，之后为续跑），返回完整状态。
- `GET /api/migration/state`：持久化状态 + 样例集群快照 + 固定配置。
- `POST /migration/reset`：重置样例集群并清空本地状态（仅演示用）。
- `POST /api/demo/namespaces/{ns}/backuppolicies/{name}/controller-edit` /
  `.../recreate`：演示用并发编辑与同名重建。

## 转换预检 API

`POST /api/convert-check`：

```json
{
  "objects": [{"apiVersion": "backup.example.com/v1alpha1", "kind": "BackupPolicy", "metadata": {"name": "nightly-db", "namespace": "prod-data"}, "spec": {}}],
  "target_api_version": "backup.example.com/v2",
  "max_requests": 8
}
```

返回首批结论、逐项结论（`status` 为 `compatible` / `incompatible` /
`unverified`）、请求记录、`requests_used`、`budget_exhausted` 和汇总。Webhook
地址只能由部署配置提供，请求体里不接受 URL。

## 验证

```bash
python3 -m pytest tests -q             # 单元/集成测试（含迁移引擎与页面）
python3 scripts/smoke.py http://127.0.0.1:8000            # 转换预检冒烟
python3 scripts/smoke_migration.py http://127.0.0.1:8000  # 迁移与续跑冒烟
```

## 已知边界

- 只支持 `apiextensions.k8s.io/v1`（Kubernetes 1.16+ 的 GA 版本），不支持已移除的 v1beta1。
- 单次最多 16 个对象、回调预算最多 64 次（防止误操作打爆 webhook）。
- 探测过程是同步的：整页请求会等所有子请求完成，最长约为
  `预算 × WEBHOOK_TIMEOUT_SECONDS`。
- webhook 不做鉴权（与 Kubernetes 内部调用场景一致）；如需 TLS/客户端证书，
  需在生产部署时挂载相应配置，当前未实现。
- 演示 webhook 的转换逻辑只覆盖 `BackupPolicy` 的几个字段，仅用于验证探测逻辑，
  不是生产转换实现。
- 迁移轮次同步执行：一轮内逐对象串行 GET / 转换 / 条件 PUT，对象很多时页面会
  等待较久；生产实现应改为队列/控制器式的异步任务。
- 迁移状态存本地 JSON 文件（单实例、无锁竞争以外的协调机制），多副本部署时需
  换成带租约的共享存储；样例 API 为内存态 + 快照，不是真正的 etcd/apiserver。
- 迁移只处理 `BackupPolicy` 一种 CRD，且本轮 CRD UID 与 storage 版本固定；
  通用化到多 CRD 需要把固定参数改为按 CRD 配置。
