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
