# 本地消息代理（Python + SQLite）

一个仅依赖 Python 3.11+ 标准库的本地消息代理。它支持：

- 构建、部署、发布等服务各自通过 HTTP 连接，按频道并发发布事件；
- 值班程序以稳定订阅名连接，订阅一个或多个频道/前缀；
- 新订阅只接收建立提交之后、且按事件提交时有效范围匹配的事件；
- 每次订阅范围创建/变更都在该订阅的交付流中追加带新范围的交接标记；
- 事件和标记按全局提交顺序逐项交付，先处理旧范围积压，再在标记处切换规则；
- 严格逐项确认：只能确认当前交付项，确认后才能领取下一项；
- 订阅者重连或代理重启后，从 SQLite 中记录的首个未确认项继续；
- 本地分批清理无人需要的事件正文，离线订阅待处理正文保留；
- 发布事务只写固定数量的状态字段，逻辑写入字节数与匹配订阅数无关；
- 附带 19 条本地模拟发布数据、订阅配置、HTTP 接口文档和 80 秒内可跑完的自检命令。

详细接口见 [`docs/API.md`](docs/API.md)。

## 一条测试命令

在项目根目录执行：

```bash
python3 scripts/self_test.py
```

也可以使用隔离模式：

```bash
python3 -I scripts/self_test.py
```

另有专门复现并发领取与重连交接的自检命令：

```bash
python3 scripts/reconnect_race_test.py
```

它会并发交错领取、范围变更与发布，验证：

- 领取总是返回同一个提交状态和事件提交时的有效范围，确认只推进当前领取的
  事件或交接标记；
- 重连后按最后确认的范围（`scope_at_ack`）处理旧积压，遇到下一条标记才切换；
- 确认回包丢失时按实际提交结果恢复：未提交的标记/事件可重领，已提交的确认可
  重复确认；
- 升级（旧库迁移出 `acked_item_seq` 列和 `delivery_claims` 表）与代理重启后，
  已有订阅、交付 ID 和持久游标继续可用。

自检 `scripts/self_test.py` 该命令会自动：

1. 启动两个真实的 HTTP broker 子进程（临时端口、临时 SQLite 目录）；
2. 并发发布 `data/simulated_events.jsonl` 中的 19 条模拟事件；
3. 启动真实 CLI 值班 worker，验证标记、事件和确认；
4. 构造旧范围积压、范围变更标记、错误确认、代理重启和断点续传；
5. 验证重启前后 `commit_seq`/提交日志可比较；
6. 验证分批清理、离线正文保留，以及清理期间独立客户端发布和确认；
7. 用 1/32/64 个匹配订阅测量发布逻辑写入字节上界。

当前环境实测（连续多次运行）：

```text
[selftest] ALL CHECKS PASSED: 65 checks in about 1.0–2.0s
[reconnect-race] ALL CHECKS PASSED: 51 checks in about 0.3s
```

远低于 80 秒限制；不需要安装依赖，因此没有依赖安装时间。脚本退出码为 `0`
表示全部通过，非 `0` 表示失败并输出首个失败项和服务器日志路径。

## 目录结构

```text
/workspace
├── README.md
├── requirements.txt                # 空依赖说明：仅标准库
├── data
│   ├── simulated_events.jsonl      # 19 条本地模拟发布事件
│   └── simulated_subscriptions.json# 三个值班频道订阅示例
├── docs
│   └── API.md                      # 完整 HTTP 接口与语义说明
├── broker
│   ├── accounting.py               # SQLite 字段值存储编码字节计量
│   ├── scope.py                    # 范围规范化与提交时匹配
│   ├── storage.py                  # SQLite schema 和持久化写入
│   ├── broker.py                   # 提交排序、流合并、确认、清理
│   ├── api.py                      # ThreadingHTTP HTTP/JSON 服务
│   ├── client.py                   # 标准库 HTTP 客户端
│   ├── worker.py                   # 值班程序示例循环
│   └── cli.py                      # serve/publish-file/worker/cleanup/log
└── scripts
    ├── self_test.py                # 80 秒内完成的端到端测试
    ├── reconnect_race_test.py      # 并发领取与重连交接专项自检
    ├── publish_simulated.py        # 发布随项目附带的模拟数据
    └── duty_worker.py              # 启动值班 worker 的便捷入口
```

## 启动代理

```bash
cd /workspace
python3 -m broker.cli serve --db data/broker.db --host 127.0.0.1 --port 18080
```

看到下面输出表示已就绪：

```text
BROKER_READY http://127.0.0.1:18080 db=data/broker.db pid=...
```

数据库是普通 SQLite 文件；WAL 模式下会在同目录产生 `broker.db-wal` 和
`broker.db-shm`，属于正常持久化文件。停止服务用 `Ctrl+C`。

检查健康：

```bash
python3 -m broker.cli health --url http://127.0.0.1:18080
```

## 发布模拟数据

另开一个终端：

```bash
cd /workspace
python3 scripts/publish_simulated.py --concurrency 8
```

等价的模块命令：

```bash
python3 -m broker.cli publish-file \
  --url http://127.0.0.1:18080 \
  --file data/simulated_events.jsonl \
  --concurrency 4
```

每行是一条 JSON 事件，包含 `event_id`、`channel`、`event_type`、`headers` 和
`body`。发布输出会给出每条事件的 `commit_seq`、匹配订阅数和本次逻辑写入字节数。

也可以直接发布单条事件：

```bash
curl -sS -X POST http://127.0.0.1:18080/v1/publish \
  -H 'Content-Type: application/json' \
  -d '{
    "channel": "build",
    "event_type": "build.started",
    "body": "build #1001 started"
  }'
```

## 启动值班程序

再开三个终端，分别运行构建、部署和发布值班程序：

```bash
cd /workspace

python3 scripts/duty_worker.py --name duty-build   --channels build
python3 scripts/duty_worker.py --name duty-deploy  --channels deploy
python3 scripts/duty_worker.py --name duty-release --channels release
```

`--name` 是稳定订阅标识。worker 首次运行会创建订阅；之后重连或重启 worker 会
复用同一订阅和 SQLite 确认游标，从首个未确认项继续。

worker 的处理顺序是：

1. `/next` 领取当前项；服务端在同一提交状态下返回该项及其提交时的有效范围，
   并持久记录本次领取（`delivery_claims`）；
2. 如果是 `marker`，打印 `HANDOFF` 并把本地处理规则切换为标记中的新范围；
3. 如果是 `event`，打印频道、序号、事件 ID 和正文；
4. 处理成功后用返回的精确 `delivery_id` 调用 `/ack`；服务端只接受实际领取到的
   那个事件或标记；
5. 只有确认当前项后，下一轮才会领取下一项。

重连时 worker 不会直接采用订阅的“当前范围”，而是采用最后确认项处的有效范围
（接口返回的 `scope_at_ack`）：范围变更发生在离线期间时，旧范围积压先按旧规则
处理，直到消费到下一条交接标记才切换。

只想运行固定数量的交付项（例如演示）可加 `--max-items 2`：

```bash
python3 scripts/duty_worker.py --name duty-build --channels build --max-items 2
```

## 变更订阅范围

范围变更会分配新的全局 `commit_seq`，并向该订阅流中追加交接标记。可以直接用
稳定名称作为 URL 键：

```bash
curl -sS -X POST http://127.0.0.1:18080/v1/subscriptions/duty-build/scope \
  -H 'Content-Type: application/json' \
  -d '{"channels":["build","deploy"]}' | python3 -m json.tool
```

返回中的 `commit_seq`、`scope_revision`、`marker_id` 和 `previous_scope` 可用于
核对提交先后。若该订阅还有旧范围积压，交付顺序为：

```text
旧范围匹配的事件（按 commit_seq）
→ scope_changed 交接标记（带新范围）
→ 新范围匹配的后续事件
```

查看持久化提交历史：

```bash
python3 -m broker.cli commit-log --url http://127.0.0.1:18080 --limit 200
```

重启代理后再次查询，旧记录的 `seq/kind/ref` 不变，新提交序号继续递增。

## 清理事件正文

先预览可回收内容：

```bash
python3 -m broker.cli cleanup --url http://127.0.0.1:18080 --dry-run
```

执行完整分批清理：

```bash
python3 -m broker.cli cleanup --url http://127.0.0.1:18080 --batch-size 100
```

只删除一个小批次，制造“已删掉部分正文、仍有待回收正文”的状态：

```bash
curl -sS -X POST http://127.0.0.1:18080/v1/admin/cleanup \
  -H 'Content-Type: application/json' \
  -d '{"batch_size":3,"max_batches":1}' | python3 -m json.tool
```

清理会保留任何订阅尚未确认流项所需的正文；从未连接的离线订阅也不例外。每个
批次是独立短事务，因此清理过程中其他客户端仍可发布和确认。

## 写入字节上界的设计

发布事务只写：

- `meta.commit_seq` 序号状态；
- `commit_log` 一条提交审计记录；
- `events` 一条事件记录（含正文和元数据）。

它**不在发布时为每个匹配订阅写交付行**。匹配关系在交付时通过只追加的范围标记
历史和事件提交序号确定性还原，因此发布写入量不随匹配订阅数增长。

`broker/accounting.py` 对每个新增或改写的持久化字段值按 SQLite 字段载荷编码
累计：TEXT 按 UTF-8 字节，BLOB 按原始字节，INTEGER 按 SQLite 整数串行编码
长度。发布响应中的 `logical_write_bytes` 和 `write_accounting.field_bytes_breakdown`
就是该次请求的累计值。自检在同一固定正文下比较 1、32、64 个匹配订阅，三者
测得相同字节数（示例环境为正文 532 字节、总写入 663 字节）。

## 编程客户端示例

```python
from broker.client import BrokerClient

client = BrokerClient("http://127.0.0.1:18080")
subscription = client.ensure_subscription(
    "duty-build", {"channels": ["build"]}
)
sub_id = subscription["subscription_id"]
local_scope = subscription["scope"]

while True:
    response = client.next_delivery(sub_id, wait_seconds=1.0)
    delivery = response.get("delivery")
    if delivery is None:
        continue

    if delivery["kind"] == "marker":
        local_scope = delivery["scope"]
        print("switch rules:", local_scope)
    else:
        print("process event:", delivery["channel"], delivery["body"])

    client.ack(sub_id, delivery["delivery_id"])
```

## 故障与恢复

- 代理进程重启：SQLite 已提交数据和确认游标保留；worker 会自动重连。交付 ID
  按 `(订阅, 流位置)` 确定性生成，重启后同一未确认项沿用同一 ID。
- worker 进程重启：使用相同 `--name` 复用订阅；若使用生成的 `subscription_id`，
  也可显式传入对应 API。重连后从首个未确认项继续，并按最后确认的范围处理积压。
- 网络超时但服务端可能已处理：重新调用 `/next` 会得到同一当前项；对已确认的
  `delivery_id` 重复 `/ack` 返回 `duplicate: true`，不会跳项。若确认回包丢失而
  服务端其实已提交，worker 会读取持久游标、按实际提交结果恢复，不重复处理。
- 领取后、确认前若并发发生了范围变更或发布：领取到的项与其提交状态一致；确认
  只推进实际领取到的当前项。若该位置的项已被插到前面的新标记挤开，旧
  `delivery_id` 会返回 `ack_not_current`，未确认项仍可重新领取后再确认。
- 升级：旧库会在启动时原地补齐 `acked_item_seq` 列和 `delivery_claims` 表；既有
  订阅、确定性交付 ID 与游标继续可用。
- 删除数据库文件并重启会创建空库；测试命令始终使用临时目录，不会修改项目内的
  `data/broker.db`。
