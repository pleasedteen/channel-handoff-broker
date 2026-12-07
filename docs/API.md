# 本地消息代理 HTTP 接口

默认地址：`http://127.0.0.1:18080`

所有请求和响应均使用 JSON（`Content-Type: application/json; charset=utf-8`）。
时间字段为 UTC ISO-8601，例如 `2026-12-07T19:54:46.569232Z`。

## 1. 提交顺序与持久化

代理为所有“发布事件”和“订阅范围变更/创建”事务维护全局单调递增的
`commit_seq`。一个事务内先分配序号，再写入提交日志、事件或范围标记，最后提交
SQLite 事务。因此：

- 发布响应中的 `commit_seq` 与范围变更响应中的 `commit_seq` 可以直接比较先后；
- 代理重启后序号不会重置；
- `GET /v1/commit-log` 可导出重启前后的提交记录进行核对。

每个订阅的交付流是以下两项按全局 `commit_seq` 合并后的有序序列：

1. 该订阅自己的范围交接标记（创建时一个 `created` 标记，每次范围变更一个
   `scope_changed` 标记）；
2. 在事件提交时，按当时最新有效范围匹配到的事件。

范围只影响之后提交的事件；旧事件不会因后续扩大/缩小范围而重新匹配。

## 2. 健康与提交日志

### `GET /health`

返回服务状态、数据库路径、进程启动时间、当前 `commit_seq` 和进程内计数。

```bash
curl -sS http://127.0.0.1:18080/health
```

### `GET /v1/commit-log?limit=200&after_seq=0`

返回按 `seq` 升序排列的提交记录：

```json
{
  "commits": [
    {"seq": 1, "kind": "subscription_created", "ref": "sub_...", "created_at": "..."}
  ]
}
```

## 3. 发布事件

### `POST /v1/publish`

请求示例：

```json
{
  "channel": "build",
  "event_type": "build.success",
  "body": "[build] api-gateway #1001 succeeded",
  "headers": {"service": "api-gateway", "run_id": "build-1001"},
  "event_id": "sim-build-003"
}
```

字段说明：

- `channel`：必填，精确频道名；
- `body`：字符串、JSON 对象/数组、数字、布尔值或 `null`。字符串按 UTF-8 存储；
  非字符串 JSON 值按规范化 JSON 的 UTF-8 字节存储；
- `body_base64`：可选，用于二进制正文；提供后优先于 `body`；
- `event_type`：可选，默认 `event`；
- `headers`：可选 JSON 对象；
- `event_id`：可选客户端稳定 ID；重复时返回 `409 event_exists`。

成功响应（HTTP `201`）：

```json
{
  "event_id": "sim-build-003",
  "commit_seq": 17,
  "channel": "build",
  "event_type": "build.success",
  "body_bytes": 46,
  "matched_subscription_count": 1,
  "matched_subscription_ids": ["sub_..."],
  "logical_write_bytes": 659,
  "write_accounting": {
    "accounting": "sqlite-field-value-encoding-v1",
    "logical_write_bytes": 659,
    "persisted_field_count": 22,
    "field_bytes_breakdown": {}
  }
}
```

`logical_write_bytes` 按本次发布新增/改写的持久化字段值编码长度累计，包含
正文、`commit_log`、全局序号辅助状态和事件元数据。发布事务不会按匹配订阅数
写入交付行，因此该字节数与匹配订阅数量无关。

## 4. 订阅与范围

范围对象格式：

```json
{
  "channels": ["build", "deploy"],
  "prefixes": ["build."]
}
```

- `channels` 为精确频道列表；特殊值 `"*"` 表示全部频道；
- `prefixes` 为频道名前缀列表；
- 也可以直接传字符串或频道数组，例如 `"build"` 或 `["build", "deploy"]`；
- 存储和返回前会规范化、去重并排序。

### `POST /v1/subscriptions`

创建值班订阅。`name` 应使用稳定名称，例如 `duty-build`，供 worker 重连后恢复
同一游标。

```bash
curl -sS -X POST http://127.0.0.1:18080/v1/subscriptions \
  -H 'Content-Type: application/json' \
  -d '{"name":"duty-build","scope":{"channels":["build"]}}'
```

主备模式增加 `"lease_enabled": true`：

```bash
curl -sS -X POST http://127.0.0.1:18080/v1/subscriptions \
  -H 'Content-Type: application/json' \
  -d '{"name":"duty-build","scope":{"channels":["build"]},"lease_enabled":true}'
```

响应包含：

- `subscription_id` / `id`：生成的稳定 ID；
- `name`；
- `scope`、`scope_revision=1`；
- `created_seq`：创建事务的全局提交序号；
- `marker_id`：创建交接标记 ID；
- `ack_position`：已连续确认的流项数量，初始为 `0`；
- `lease_enabled`：是否启用主备租约模式；
- `commit_seq`、`logical_write_bytes`。

`lease_enabled` 在创建时确定，之后不再改变。其余订阅接口在两种模式下一致。

创建标记是该订阅交付流的第 1 项。新订阅只接收 `created_seq` 之后提交且符合
当时范围的事件。

### `GET /v1/subscriptions`

列出所有订阅及其持久化游标和当前范围。

### `GET /v1/subscriptions/{subscription_id_or_name}`

按生成 ID 或稳定名称查询。例如：

```bash
curl -sS http://127.0.0.1:18080/v1/subscriptions/duty-build
```

另有 `GET /v1/subscriptions/by-name/{name}`。

### `POST /v1/subscriptions/{subscription_id_or_name}/scope`

变更范围，并在该订阅交付流中追加一个带新范围的交接标记：

```bash
curl -sS -X POST http://127.0.0.1:18080/v1/subscriptions/duty-build/scope \
  -H 'Content-Type: application/json' \
  -d '{"scope":{"channels":["build","deploy"]}}'
```

响应关键字段：

```json
{
  "subscription_id": "sub_...",
  "previous_scope": {"channels": ["build"], "prefixes": []},
  "scope": {"channels": ["deploy", "build"], "prefixes": []},
  "scope_revision": 2,
  "commit_seq": 42,
  "marker_id": "mkr_...",
  "marker_seq": 42,
  "committed_at": "..."
}
```

因为标记与旧积压事件都按 `commit_seq` 排序，若变更前还有未处理的旧范围事件，
worker 会先逐项收到旧事件，然后才收到标记；在标记处理函数中切换本地规则后，
后续事件才按新范围解释。

## 5. 领取与确认

### `POST /v1/subscriptions/{id}/next`

领取当前第一个未确认交付项。请求体可带：

```json
{"wait_seconds": 1.0}
```

`wait_seconds` 最大 30；也可以使用 `GET /v1/subscriptions/{id}/next?wait_seconds=1`。

有交付项时：

```json
{
  "delivery": {
    "delivery_id": "dlv:sub_...:3",
    "position": 3,
    "kind": "marker",
    "seq": 42,
    "marker_id": "mkr_...",
    "revision": 2,
    "scope": {"channels": ["build", "deploy"], "prefixes": []}
  },
  "ack_position": 2,
  "next_position": 3,
  "stream_length": 7
}
```

事件项还包含 `event_id`、`channel`、`event_type`、`headers`、`body`、
`body_size`、`body_available` 等字段；二进制正文以 `body_base64` 返回。

队列暂时为空时：

```json
{"delivery": null, "ack_position": 5, "next_position": 6, "stream_length": 5}
```

在当前项确认前重复调用 `/next`，会返回同一个当前项和同一个 `delivery_id`。

### `POST /v1/subscriptions/{id}/ack`

只确认请求中指定的当前交付项：

```bash
curl -sS -X POST http://127.0.0.1:18080/v1/subscriptions/sub_.../ack \
  -H 'Content-Type: application/json' \
  -d '{"delivery_id":"dlv:sub_...:3"}'
```

成功：

```json
{
  "acknowledged": true,
  "duplicate": false,
  "subscription_id": "sub_...",
  "ack_position": 3,
  "delivery_id": "dlv:sub_...:3"
}
```

如果请求的不是当前项，返回 `409 ack_not_current`，并在 `details.current_delivery_id`
中给出当前应确认项；游标不会前进。重复确认已经确认过的 `delivery_id` 返回
`duplicate: true`，不会重复推进。

订阅者重连、worker 重启或代理重启后，`ack_position` 从 SQLite 恢复；下一次
`/next` 仍返回首个未确认项。

## 5b. 主备租约模式（可选）

订阅创建时传 `lease_enabled: true` 后，同一订阅同一时刻只允许一个“现任”worker
领取与确认。其它 worker 作为备机运行，不领取、不确认。未开启该模式的订阅完全
沿用上面的原行为。

### `POST /v1/subscriptions/{id}/lease`

现任领取或续期（心跳）：

```json
{"holder": "worker-a", "lease_ms": 3000}
```

- 首次领取或资格到期后的接班：分配新的 `lease_token`，`lease_generation + 1`，
  返回 `lease_acquired: true`；
- 现任在资格未到期时续期：保持同一 `lease_token`/`lease_generation`，只延长
  `lease_expires_ms`，返回 `lease_acquired: false`。因此单项处理再久，只要持续
  续期，备机就不会接班；
- 资格仍有效时由其他 holder 尝试领取，返回 `409 lease_not_available`；
- 现任失联且 `lease_expires_ms` 已过后，任意候选取代成功，成为新的现任。

响应示例：

```json
{
  "lease_acquired": true,
  "subscription_id": "sub_...",
  "holder": "worker-a",
  "lease_token": "lea_...",
  "lease_generation": 3,
  "lease_expires_ms": 1790000000000
}
```

`GET /v1/subscriptions/{id}/lease` 返回当前租约状态：

```json
{
  "subscription_id": "sub_...",
  "lease_enabled": true,
  "lease_holder": "worker-a",
  "lease_generation": 3,
  "lease_expires_ms": 1790000000000,
  "lease_active": true,
  "remaining_ms": 2810
}
```

### `POST /v1/subscriptions/{id}/lease-release`

现任主动交还（可选）：

```json
{"lease_token": "lea_...", "lease_generation": 3}
```

交还后租约变为无主，任意备机可立即领取。旧令牌返回 `409 stale_lease`。

### 租约模式下的 `/next` 与 `/ack`

请求体除原有字段外，必须带上当前租约：

```json
{"wait_seconds": 1.0, "lease_token": "lea_...", "lease_generation": 3}
```

```json
{"delivery_id": "dlv:sub_...:4", "lease_token": "lea_...", "lease_generation": 3}
```

规则：

- 没有当前租约/代际：`409 lease_required`，不会领取或推进游标；
- 令牌或代际不是当前任期（旧现任的迟到请求），即使请求里的 `delivery_id` 恰好
  是当前未确认项：`409 stale_lease`，游标不动；
- 任期正确但资格已到期：`409 lease_expired`，需先续期；
- 任期正确：照常领取/确认，确认记录写入当次 `lease_generation`。

备机接班后，从数据库中的首个未确认项 `ack_position` 继续，因此积压事件和范围
交接标记按原 `commit_seq` 顺序处理，不跳过、不重排。代理重启前后租约状态、
代际与游标都持久化在 SQLite，迟到请求仍被拒绝。`lease_generation` 持久化在
`ack_log` 中，便于审计哪一任期确认了哪一项。

未开启主备的订阅：带不带租约参数都会被忽略，行为与第 5 节完全相同。

## 6. 本地正文清理

### `POST /v1/admin/cleanup`

删除所有订阅的待处理流都不再需要的事件正文。判断时会展开每个订阅的历史范围
标记和提交顺序，只保留满足以下条件之一的正文：

- 属于某个订阅中 `position > ack_position` 的未确认/待领取事件；
- 即使用户从未连接的离线订阅，其完整待处理流中的事件正文也会保留。

请求示例：

```json
{"dry_run": false, "batch_size": 200, "max_batches": 0, "batch_delay_seconds": 0}
```

- `batch_size`：每个短事务最多删除的正文数；
- `max_batches=0`：持续批处理直到没有可回收正文；
- `max_batches=1, batch_size=3`：只完成一轮中的一个小批，便于制造“已删一部分、
  仍有待回收正文”的状态；
- 每个批次独立提交，批次之间发布和确认请求可以正常完成。

响应示例：

```json
{
  "dry_run": false,
  "batches": 3,
  "deleted_bodies": 600,
  "deleted_bytes": 128000,
  "reclaimable_remaining": 0,
  "retained_needed_bodies": 12,
  "retained_needed_bytes": 4096
}
```

`GET /v1/admin/cleanup` 返回当前清理报告，不执行删除。

命令行：

```bash
python3 -m broker.cli cleanup --url http://127.0.0.1:18080 --dry-run
python3 -m broker.cli cleanup --batch-size 100
```

清理只把 `events.body` 置为 `NULL` 并设置 `body_deleted=1`、
`body_reclaimed_at`；事件元数据和提交序号保留。

## 7. 错误格式

```json
{
  "error": {
    "code": "ack_not_current",
    "message": "The requested delivery is not the current unacknowledged item; ...",
    "details": {}
  }
}
```

常见状态：`400 invalid_*`、`404 not_found`、`409 conflict / event_exists /
subscription_exists / ack_not_current / lease_not_available / lease_required /
stale_lease / lease_expired / lease_not_enabled`、`413 payload_too_large`、
`500 internal_error`。
