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

## 6. 本地正文清理（按轮）

清理以**轮（round）**为单位推进。每一轮在创建的瞬间冻结自己的目标集合，之后
按批次推进，代理重启后仍可查到并继续同一轮。

### 目标集合的冻结规则

`POST /v1/admin/cleanup/rounds` 创建一轮。轮创建事务会：

1. 读取当前全局 `commit_seq` 作为高水位 `target_high_water_seq`；
2. 快照当时每个订阅的 `ack_position`；
3. 仅把**此刻已可回收**（所有订阅的待处理流都不再需要）**且正文仍在库**
   （`body_deleted=0` 且 `body IS NOT NULL`）、且 `seq <= 高水位` 的事件纳入目标。

因此：

- 轮创建之后新提交的事件，即使可回收，也不属于这一轮（目标范围照旧，只处理
  启动时已存在的候选）；
- 判断会展开每个订阅的历史范围标记和提交顺序，离线（从未连接）订阅待处理流
  中的正文同样保留；
- 冻结后的目标集合持久化在 SQLite 中，不随后续确认、删除或重启而变化。

### 按批次推进与三类计数

`POST /v1/admin/cleanup` 在一个已创建的轮上跑批次（不带 `round_id` 时会自动
创建一轮并跑完）。每个批次是独立短事务，提交后即可停机；批次之间其他客户端
照常发布和确认。

每个轮的进度把固定目标集合分成互不重叠的三部分，并同时给出条数和正文字节数：

- `round_deleted_count` / `round_deleted_bytes`：本轮自己删掉的；
- `other_round_deleted_count` / `other_round_deleted_bytes`：目标里已扫描、但
  正文被另一轮先删掉的（本轮不重计、不重复删除）；
- `pending_count` / `pending_bytes`：还待处理的。

另有 `target_count` / `target_bytes` 为目标总量，
`partition_consistent=true` 表示三类计数之和恰好等于目标总量。

请求示例（继续指定轮，每批最多 100 条，本轮最多跑 3 批）：

```json
{
  "round_id": "rnd_...",
  "batch_size": 100,
  "max_batches": 3,
  "batch_delay_seconds": 0
}
```

- `batch_size`：每个短事务最多处理的目标正文数；
- `max_batches=0`：持续批处理直到该轮目标全部处理完；
- `max_batches=1, batch_size=3`：只跑一个小批，制造“已提交一批、轮仍 active”
  的状态，便于停机/重启后续跑；
- 每个批次独立提交，批次之间发布和确认请求可以正常完成。

响应示例：

```json
{
  "round_id": "rnd_...",
  "status": "active",
  "target_high_water_seq": 21,
  "cursor_seq": 12,
  "target_count": 8,
  "target_bytes": 2048,
  "round_deleted_count": 3,
  "round_deleted_bytes": 768,
  "other_round_deleted_count": 0,
  "other_round_deleted_bytes": 0,
  "pending_count": 5,
  "pending_bytes": 1280,
  "batches": 1,
  "partition_consistent": true,
  "retained_needed_bodies": 3
}
```

### 停机与重启续跑

轮状态（高水位、游标 `cursor_seq`、累计删除计数、目标集合、订阅快照）全部在
SQLite 中。代理在批次提交后停机，重启后用同一个 `round_id` 调用
`POST /v1/admin/cleanup` 即可继续原轮；已提交的删除不会被重新计数。对已完成的
轮再次调用是幂等的，不会再删除任何正文。

### 查询轮进度

```bash
# 列出所有轮
curl -sS http://127.0.0.1:18080/v1/admin/cleanup/rounds

# 查询单轮进度（三类计数与字节数）
curl -sS http://127.0.0.1:18080/v1/admin/cleanup/rounds/rnd_...
```

`GET /v1/admin/cleanup` 仍返回全局清理报告（不执行删除），并额外给出
`active_rounds`。

命令行：

```bash
# 预览当前全局可回收情况（不创建轮、不删除）
python3 -m broker.cli cleanup --url http://127.0.0.1:18080 --dry-run

# 创建一轮并跑一个小批（轮 id 打到 stderr，JSON 结果在 stdout）
python3 -m broker.cli cleanup --create-round --batch-size 3 --max-batches 1

# 继续已有轮直到完成
python3 -m broker.cli cleanup --round-id rnd_... --batch-size 100

# 查看轮进度（不带 --round-id 列出全部轮）
python3 -m broker.cli cleanup-round --round-id rnd_...
```

### 轮启动写入量上界

轮创建事务只写：一行轮元数据、每个现存订阅一行 ack 快照，以及每个目标一行
**定宽整数**（事件 `seq` 与轮启动时记录的 `body_size`，不含正文本身）。因此
轮启动的逻辑写入量与候选**正文大小无关**：目标数相同时，128 字节正文与
4096 字节正文的轮启动写入字节数完全相同；每个目标只是一个固定整数开销。

清理只把 `events.body` 置为 `NULL` 并设置 `body_deleted=1`、
`body_reclaimed_at`；事件元数据和提交序号保留，交付顺序与确认游标不受影响。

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
