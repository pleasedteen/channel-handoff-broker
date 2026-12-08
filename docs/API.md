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

响应包含：

- `subscription_id` / `id`：生成的稳定 ID；
- `name`；
- `scope`、`scope_revision=1`；
- `created_seq`：创建事务的全局提交序号；
- `marker_id`：创建交接标记 ID；
- `ack_position`：已连续确认的流项数量，初始为 `0`；
- `commit_seq`、`logical_write_bytes`。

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
    "delivery_id": "dlv:sub_...:marker:mkr_...",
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

`delivery_id` 是与流项持久身份绑定的稳定标识，格式为
`dlv:<subscription_id>:<item_ref>`：

- 交接标记：`dlv:<sub>:marker:<marker_id>`；
- 事件：`dlv:<sub>:event:<commit_seq>`。

`position` 只是该项在“当前重建流”中的 1 基序号，用于展示和顺序核对；确认以
`delivery_id` 的稳定身份为准。即使并发换范围导致两次重建中某个事件和某个标记
曾落在相同的位置序号上，稳定 ID 也不会把两者混为一个确认对象。

事件项还包含 `event_id`、`channel`、`event_type`、`headers`、`body`、
`body_size`、`body_available` 等字段；二进制正文以 `body_base64` 返回。
此外每个事件都携带它在提交时匹配到的历史范围：

```json
{
  "kind": "event",
  "delivery_id": "dlv:sub_...:event:41",
  "position": 2,
  "seq": 41,
  "event_id": "evt_...",
  "channel": "build",
  "scope": {"channels": ["build"], "prefixes": []},
  "scope_json": "{\"channels\":[\"build\"],\"prefixes\":[]}",
  "matched_marker_id": "mkr_...",
  "scope_revision": 1,
  "scope_seq": 1
}
```

值班程序处理某个事件时应使用该事件自带的 `scope`（即其提交时有效的规则），
而不是订阅记录里的“当前最新范围”；标记项的 `scope` 则是该标记引入的新规则，
worker 按交付顺序在标记处切换。这样即使重连后、领取前另一个客户端推进了游标，
实际领到的事件仍按其对应历史范围处理。

队列暂时为空时：

```json
{"delivery": null, "ack_position": 5, "next_position": 6, "stream_length": 5}
```

在当前项确认前重复调用 `/next`，会返回同一个当前项和同一个 `delivery_id`。
同一请求内订阅游标行与流重建来自同一个 SQLite 快照，因此返回的交付项、位置和
`ack_position` 对应同一个有效交付状态。

### `POST /v1/subscriptions/{id}/ack`

只确认请求中指定的当前交付项：

```bash
curl -sS -X POST http://127.0.0.1:18080/v1/subscriptions/sub_.../ack \
  -H 'Content-Type: application/json' \
  -d '{"delivery_id":"dlv:sub_...:marker:mkr_..."}'
```

成功：

```json
{
  "acknowledged": true,
  "duplicate": false,
  "subscription_id": "sub_...",
  "ack_position": 3,
  "delivery_id": "dlv:sub_...:marker:mkr_...",
  "item": {"position": 3, "kind": "marker", "seq": 42, "item_ref": "marker:mkr_..."}
}
```

如果请求的不是当前项，返回 `409 ack_not_current`，并在 `details` 中给出
`current_delivery_id`、`current_item_ref` 和 `ack_position`；游标不会前进。
重复确认已经确认过的 `delivery_id` 返回 `duplicate: true`，不会重复推进。

订阅者重连、worker 重启或代理重启后，`ack_position` 从 SQLite 恢复；下一次
`/next` 仍返回首个未确认项。若确认事务已落盘但 HTTP 回包丢失，客户端重连后
看到的就是推进后的游标，从首个未确认项继续；重放同一个已确认 `delivery_id`
只会得到 `duplicate: true`。

#### 旧库升级与旧位置式 ID

旧版本的 `delivery_id` 是纯位置序号 `dlv:<sub>:<position>`。用新版代理打开旧
SQLite 数据库时：

- `subscriptions.ack_position` 与 `ack_log` 确认进度原样保留；
- 重发 `ack_log` 中已存在的旧位置式 ID，仍返回 `duplicate: true`；
- 对从未确认的旧位置式 ID 调用 `/ack`，返回 `409 ack_not_current`
  （`details.legacy_positional_id=true`），游标不前进；
- 重新调用 `/next` 会得到当前项的新稳定 `delivery_id`，按该 ID 确认即可正常
  推进；`ack_log` 中旧行保留，新确认以稳定 ID 追加。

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
subscription_exists / ack_not_current`、`413 payload_too_large`、`500 internal_error`。
