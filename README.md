# MQTT 持久会话的双边可靠投递与接管

使用消息级 MQTT QoS 2 语义，无需实现网络帧。PUBLISH、PUBREC、PUBREL、PUBCOMP 可直接作为仿真事件；in 是设备到代理，out 是代理到设备。conn 是唯一物理连接名。 单条连接内保持报文先后顺序。中断后尚未确认的出站握手仍用原编号继续；非重复的新 PUBLISH 可在上一握手结束后复用编号。

## 输入消息

每个 JSONL 文件是一段独立输入记录。每行包括整数秒点 at、消息名称 kind 与对象 record。at 代表中间件收到消息的时刻，同一秒内按行序提交。业务时间和对应回执引用写在 record 中。

- **connect**　client/conn，clean 表示另开会话，expires 为断开后保留秒数，window 为订阅侧接收窗口。
- **disconnect**　conn 从网络断开。
- **subscribe**　conn 对 topic 精确订阅。
- **publish**　conn、pid、topic/payload，in 方向的 QoS 2 发布；dup 表示重发。
- **release**　conn/pid 是设备到代理的 PUBREL。
- **outgoing**　仿真从代理接到自己的首次出站发布，conn/pid 独立；message 为源发布引用。
- **out_rec**　conn/pid 的下游 PUBREC。
- **out_comp**　conn/pid 的下游 PUBCOMP。
- **tick**　根据逻辑秒点推进过期并尝试交付。
- **restart**　代理重启。
- **inspect**　查询 client 的会话与消息。

## 示例

- resume-before-pubrel.jsonl
- expired-recipient-and-fresh-packet.jsonl

## 读取演练资料

运行环境为 Python 3.11，只使用标准库。在根目录运行以下命令可核对文件格式及读取接口。

    python3 scenario_reader.py examples
    python3 -m unittest discover -v

资料读取器会按文件统计各类参与方消息的数量。演练记录只描述各参与方交给系统的输入。

## 本地 QoS 2 代理与仿真入口

实现只依赖标准库：

- `connection.py`：区分 `client` 身份、唯一 `conn` 物理连接和带 `generation` 的持久会话；
- `messages.py` / `message.py`：演练消息、类型登记和发布内容指纹；
- `broker.py`：QoS 2 状态机、订阅匹配、扇出去重、接收窗口、过期、重启快照和诊断；
- `persistence.py`：内存或 JSON 文件状态存储；
- `simulation_client.py` / `simulate.py` / `main.py`：仿真客户端与 JSONL 入口。

运行全部演练：

```bash
python3 simulation_client.py examples
python3 simulation_client.py examples --json
python3 simulation_client.py examples --generated   # 代理先分配 pid，再采用脚本中的观察 pid
python3 simulation_client.py --live-demo             # 两个订阅者独立推进窗口
printf '%s\n' '{"at":0,"kind":"tick","record":{}}' \
  | python3 simulation_client.py --stdin            # 持续接收 JSONL 并逐行返回报告
python3 -m unittest discover -v
```

也可以让一次演练中的 `restart` 真正经过 JSON 文件重载：

```bash
python3 simulation_client.py examples/resume-before-pubrel.jsonl \
  --state /tmp/qos2-state.json
```

### 编号和身份边界

- 上游发送编号按 `(client, session generation, pid)` 保存；不同设备即使都使用 pid 4，也是不同握手。
- 下游编号按订阅会话代际独立分配/登记，和上游 pid 不共享映射。
- 相同 `client` 以 `clean=false` 且会话未过期重连时，会继续未完成的上游 release 握手和下游 PUBLISH/PUBREL 握手。
- `clean=true` 或会话过期后，会话代际加一；旧 `conn` 上的迟到 release/out_rec/out_comp 会得到 `stale_connection`，不能操作新代际中同 pid 的消息。

### 去重、扇出和窗口

- 重复 PUBLISH 且 topic/payload 等字节相同：返回当前 PUBREC/PUBCOMP 状态，不创建第二条 `Publication`。
- 同一在途 pid 的字节不同：返回 `conflict`。
- 第一次 PUBLISH 时快照命中的会话；PUBREL 成功后才向这些会话的扇出队列写消息。之后的订阅或重发 PUBREL 不会补写历史。
- `(publication_id, session_id)` 是唯一扇出台账；重复 release 和代理重启都不会重复写同一订阅队列。
- 窗口占用只统计 `await_pubrec` / `await_pubcomp` 等真实在途握手；仅入队的离线积压不占 pid。PUBREC 后未 PUBCOMP 前仍占窗口。

### 查询入口

`inspect` 行会同时给出：

- `device.pending_sender_handshakes`：设备侧/该身份还有哪些发送握手在等 PUBREL 或 PUBCOMP；
- `operations.window` 与运维 `window_diagnostics()`：哪个订阅会话 `full=true`、在途 pid 和积压数；
- `last_reconnect` / `reconnect`：本次重连是恢复还是新建，以及接续了哪些上下游 pid；
- `operations.session.active_batches`、`inflight`、`acknowledgement.acked_through_sequence`：正在发的批次和连续确认位置；
- `publication_traces_for_client` 与 `ops_diagnostics()["publications"]`：每条发布当时命中了哪些会话。
