# 线协议规格（SDD-03）

## 1. 固定头

```text
0..1   magic      0x5054（网络字节序）
2      version    1
3      type       1..10
4      serializer 1（UTF-8 JSON）
5..8   length     32 位无符号，网络字节序，1..65536
9..    body       JSON 对象
```

多字节字段一律网络字节序。消息体必须是严格 UTF-8 JSON 对象：重复键、尾随内容、非对象、非法 UTF-8 全部拒绝。标识符只允许 `[A-Za-z0-9_-]{1,64}`。streamId 在 JSON 中使用十进制字符串，范围 `0..2^62-1`。

## 2. 消息

| ID | 类型 | 字段 |
| --- | --- | --- |
| 1 | LOGIN | `clientId`、`credential` |
| 2 | LOGIN_OK | `sessionId`（UUID 字符串）、`datagram`（布尔） |
| 3 | REGISTER | `seq`（≥1）、`mappings` 数组，元素为 `id`、`protocol`（tcp/udp）、`remotePort`（1..65535） |
| 4 | REGISTER_OK | 与对应 REGISTER 完全相同的 `seq` 和 `mappings` |
| 5 | ERROR | `seq`（登录错误为 0）、`code`，可选 `mappingId` |
| 6 | PING | `seq`（≥1） |
| 7 | PONG | `seq`（≥1） |
| 8 | OPEN | `streamId`（十进制字符串）、`id`、`protocol` |
| 9 | OPEN_OK | 空对象 `{}` |
| 10 | OPEN_ERR | `code` |

错误码：`AUTH`、`SESSION_BUSY`、`BAD_STATE`、`INVALID_MAPPING`、`FORBIDDEN`、`CONFLICT`、`UNSUPPORTED`、`BIND_FAILED`、`UNKNOWN_MAPPING`、`CAPACITY`、`CONNECT_TIMEOUT`、`CONNECT_FAILED`。

## 3. 控制流与业务流

- 客户端登录后创建唯一双向控制流，首帧 LOGIN；服务端只接受该连接的第一条双向流（streamId 0）作为控制流。
- 控制流只承载控制消息；收到业务类消息或非法帧关闭会话。
- 服务端为每个 TCP 访客创建一条新的双向流，首帧 OPEN；客户端校验 `streamId` 与原生 streamId 一致。
- 客户端回复 OPEN_OK 后立即切换到原始字节模式；同一次读取中帧尾剩余字节属于业务数据，必须保序交给转发器，且不能被解释为控制帧。
- UDP 关联双向流只承载 OPEN/OPEN_OK/OPEN_ERR 和关闭；载荷只走 DATAGRAM。流上出现原始字节是协议错误。
- DATAGRAM 载荷格式为 `8 字节无符号 streamId（网络字节序）+ 原始 UDP 数据报`；允许空载荷，但总长必须 ≤ 8 字节 + 当前可发送上限。

## 4. 黄金样例

| 样例 | 十六进制 |
| --- | --- |
| OPEN_OK | `5054010901000000027b7d` |
| PING seq=1 | `5054010601000000097b22736571223a317d` |
| UDP streamId=1 空载荷 | `0000000000000001` |

## 5. 解码器规则

- 半帧等待更多字节；粘帧逐帧输出；长度 0 或大于 65536 立即失败。
- 控制解码器只接受类型 1..7；握手解码器只接受 OPEN、OPEN_OK、OPEN_ERR，且握手流只允许一个握手帧。
- TCP 握手成功后解码器移除，`ByteToMessageDecoder` 把剩余 cumulation 作为 `ByteBuf` 交给下一个处理器。
- 非法控制帧关闭会话；非法 OPEN 只让对应流回 OPEN_ERR 或复位，不结束会话。
