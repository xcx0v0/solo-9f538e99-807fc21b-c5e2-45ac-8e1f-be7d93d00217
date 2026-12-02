# CRD 转换兼容性预检

升级 Kubernetes 备份策略 CRD 前，用真实 `ConversionReview` v1 请求探测已配置的
webhook：在有限回调次数内尽量多地确认哪些对象能直接转换，并把需要先改的旧策略
指出来。任何结论都必须有直接证据；拿不到证据的对象一律标为**待核实**。

## 快速开始

```bash
docker compose up --build
# 打开 http://localhost:8000
```

页面默认填入 `samples/backup-policies.json`（含 2 个旧策略），目标 apiVersion
`backup.example.com/v2`，Webhook 由 `WEBHOOK_URL` 环境变量配置为
`http://webhook:8080/convert`。

本地不带 Docker 运行：

```bash
python3 -m pip install -r requirements-dev.txt
WEBHOOK_URL=http://127.0.0.1:8080/convert uvicorn app.main:app --port 8000
uvicorn sample_webhook.main:app --port 8080
python3 scripts/smoke.py http://127.0.0.1:8000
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

## API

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
python3 -m pytest tests -q          # 38 个单元/集成测试
python3 scripts/smoke.py http://127.0.0.1:8000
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
