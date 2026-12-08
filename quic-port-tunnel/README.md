# QUIC 端口隧道

本目录包含 Java 11 静态 TCP/UDP 映射客户端与服务端。使用 Netty QUIC、TLS 公钥固定、静态端口授权和受限流量预算。需求来源、实施顺序、线格式和三层测试见 [规格](specs/spec.md)、[计划](specs/plan.md)、[协议](specs/wire.md) 和 [子任务](specs/tasks.md)。

## 独立构建与测试

需要 JDK 11 或更新版本。测试工具还需要 Python 3 和 OpenSSL。构建依赖使用 `dependencies.json` 锁定并放在 `lib`。测试进程、临时文件、证书和 native 解包使用 `build`。Windows PowerShell 进入本目录后执行以下命令。

```powershell
./scripts/prepare.ps1
./scripts/build.ps1
./scripts/test.ps1
```

缺少缓存时，`./scripts/prepare.ps1 -Download` 按清单直接下载到本目录并验证 SHA-256。真实 QUIC 测试会在本机回环地址建立 UDP 和 TCP 监听。验收环境中，受限执行导致 Windows 的 quiche TLS 初始化崩溃，测试在允许本机回环和 native 初始化的环境下运行。

## 启动

创建 `runtime`，在其中持久保存 PKCS#12 私钥和证书，别名为 `tunnel`。当前身份加载器使用空 PKCS#12 口令，依赖文件访问权限保护私钥。临时测试身份由测试脚本自动生成。下面从已有的 `runtime/key.pem` 和 `runtime/cert.pem` 创建身份，在 `runtime/office.token` 写入单独生成的高熵凭据。

```powershell
openssl pkcs12 -export -name tunnel -inkey runtime/key.pem -in runtime/cert.pem -out runtime/identity.p12 -passout pass:
$work = (Resolve-Path build/tmp).Path
$jvm = @("-Djava.io.tmpdir=$work", "-Dio.netty.native.workdir=$work", "-cp", "build/classes;lib/*")
java @jvm tunnel.quic.bootstrap.Main public-key runtime/identity.p12 runtime/server-public.pem
java @jvm tunnel.quic.bootstrap.Main server config/server.example.yml
```

另一终端以相同 JVM 参数运行 `java @jvm tunnel.quic.bootstrap.Main client config/client.example.yml`。服务端和客户端分别加载各自配置。先用可信渠道传递公钥文件和客户端凭据，再指向实际服务器。示例绑定地址和目标都在回环接口。

客户端打出带会话 ID 的 `state=READY` 表示注册完成。服务端记录绑定数，会话和转发状态每五秒输出一次。关闭时先撤销接入并按配置期限排空 TCP。切换旧端口时先停止旧监听并等待释放，再启动新两端。回退时先释放新监听，再恢复旧两端。

## 对照基准

在同一台机器上先后运行旧版和新版，使用相同 TCP echo、载荷、并发级别和回环链路。对照脚本固定旧版 JAR 摘要，记录原始时延样本、吞吐、p95/p99 和两端 JVM 的峰值 RSS。先从仓库根目录将旧版发行包复制到本目录的 `build/baseline/legacy-tunnel-0.4.1.jar`，然后在本目录执行。

```powershell
python -B scripts/benchmark.py --output evidence/loopback-benchmark.json
```

回环结果对应无人工 RTT 与丢包的条件。跨节点比较应在同一可控链路对两个传输叠加等量时延和丢包，并记录真实链路度量。详见 [验收记录](evidence/verification.md)。

