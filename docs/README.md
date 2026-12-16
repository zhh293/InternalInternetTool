# 项目文档索引

| 主题 | 文档 |
|---|---|
| 项目概览、构建、配置与三条实现线 | [项目README](../README.md) |
| QUIC/TCP v2 设计与需求原文 | [QUIC 端口隧道重构设计](QUIC端口隧道重构设计.md) |
| v2 构建、配置、传输和首版边界 | [quic-port-tunnel-v2 README](../quic-port-tunnel-v2/README.md) |
| v2 本地观测面板（HTTP/SSE、快照、安全） | [面板规格](../quic-port-tunnel-v2/specs/panel.md) |
| v2 测试与性能验收 | [v2 验收记录](../quic-port-tunnel-v2/evidence/verification.md) |
| 首个独立 QUIC 实现 | [quic-port-tunnel README](../quic-port-tunnel/README.md) |
| 公网下载、初始化、启动与Release流程 | [快速启动与发布](快速启动与发布.md) |
| 发布内容与失败记录 | [发布记录](发布记录.md) |
| 0.4.1 架构、协议、管理API和资源边界 | [开发文档](../开发文档.md) |
| 性能与协议测试证据总览 | [评测归档索引](../benchmarks/README.md) |
| 归档发现的隔离问题、影响及修正 | [评测限制与归档复核](评测限制与归档复核.md) |
| 常规HTTP场景性能比较 | [首轮性能报告](../benchmarks/20261031/性能比较报告.md) |
| 后续协议补测与已发现边界 | [多协议测试报告](../benchmarks/20261031-protocols/多协议测试报告.md) |

评测包含公开报告、逐请求数据、资源记录、执行日志、脚本及实际被测JAR的校验值。首轮场景评分不代表全协议兼容性，应结合后续补测阅读。
