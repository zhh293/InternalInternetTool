# port-tunnel/1 线协议

头部依次为 16 位 magic `0x5054`，版本 `1`，消息类型，序列化器 `1`，32 位无符号体长。多字节字段采用网络字节序，体长范围 1–65536。JSON 为严格 UTF-8 对象。标识符由 ASCII 字母、数字、下划线、连字符组成，长度 1–64。QUIC streamId 范围为 0 至 2^62−1。TCP 字节模式的首个字节紧随 OPEN_OK。

| ID | 类型 | 内容 |
| --- | --- | --- |
| 1 | LOGIN | clientId、credential |
| 2 | LOGIN_OK | sessionId、datagram |
| 3 | REGISTER | seq、mappings 数组，元素为 id、protocol、remotePort |
| 4 | REGISTER_OK | seq、mappings，与请求批次完全相同 |
| 5 | ERROR | seq、code、mappingId（可选） |
| 6 | PING | seq |
| 7 | PONG | seq |
| 8 | OPEN | streamId（十进制字符串）、id、protocol |
| 9 | OPEN_OK | 空对象 |
| 10 | OPEN_ERR | code |

错误码为 AUTH、SESSION_BUSY、BAD_STATE、INVALID_MAPPING、FORBIDDEN、CONFLICT、UNSUPPORTED、BIND_FAILED、UNKNOWN_MAPPING、CAPACITY、CONNECT_TIMEOUT、CONNECT_FAILED。非法帧通过关闭控制连接或复位业务流处理。请求和心跳序号为正整数，登录错误使用序号 0。

样例 `5054010901000000027b7d` 为 OPEN_OK。样例 `5054010601000000097b22736571223a317d` 为 PING 序号 1。UDP 样例 `0000000000000001` 表示 streamId 1 的空载荷。DATAGRAM 协商上限含 8 字节编号，关联流只承载握手及关闭。

