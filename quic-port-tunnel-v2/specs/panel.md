# 本地观测面板规格（SDD-05）

本文定义客户端与服务端进程内置的只读观测面板。面板不是隧道数据面的一部分，不改变
`wire.md` 的 `port-tunnel/1` 线协议；它只在进程内监听一个 HTTP 地址，向浏览器提供
配置、映射、会话、绑定和指标快照。

## 1. 目标与非目标

**目标**

- 客户端进程可查看：传输模式、服务端端点、clientId、连接数、每条连接（link）的
  状态/代次/会话 ID/EventLoop/活动流/预算用量、本地映射（含本地目标地址）、累计
  流量、重连与错误计数。
- 服务端进程可查看：监听端点、绑定地址、ioThreads、clientId 权限（协议与端口段）、
  已认证会话、端口绑定（成员数、访客数）、累计流量、拒绝与关闭原因。
- 页面在无外网、无构建工具、无前端框架的条件下直接由 JAR 内静态资源提供。
- 实时更新优先使用 SSE，断线自动回退为轮询；页面在标签页隐藏时暂停绘制。
- 面板只读：不提供断开、重连、改映射、下发配置等写操作。

**非目标**

- 不提供公网管理入口，不做多用户登录、RBAC、审计日志。
- 不暴露凭据、私钥、证书内容、完整配置原文。
- 不替代日志与基准脚本；不持久化历史指标。

## 2. 需求（R10）

| 编号 | 需求 | 可观察结果 |
| --- | --- | --- |
| R10.1 配置 | 两端可选 `panel:` 段：`listen`（默认 `127.0.0.1:9090`）、`tokenFile`、`refreshMillis`（默认 1000，范围 250–60000）。未配置时完全不启动监听 | 不配 `panel` 无新增端口；配错端口/类型启动失败；配置 token 后无凭证请求返回 401 |
| R10.2 绑定安全 | 面板监听非回环地址时必须配置 token，否则启动失败；token 比较使用常量时间；响应带 `X-Content-Type-Options: nosniff`、`X-Frame-Options: DENY`、`Referrer-Policy: no-referrer` 与 CSP | 非回环 + 无 token 无法启动；错误 token 401；正确 token 200；响应头齐全 |
| R10.3 只读 HTTP | `GET /` 返回页面；`GET /app.js`、`GET /style.css`、`GET /favicon.svg` 返回静态资源；`GET /api/health`、`GET /api/snapshot`、`GET /api/events` 返回健康、快照、SSE；非 GET 返回 405；未知 API 返回 404 JSON | 每个路由状态码与 Content-Type 正确；静态资源带 ETag，条件请求返回 304 |
| R10.4 快照模式 | `/api/snapshot` 返回 `role`、`transport`、`uptimeMillis`、`sampledAt`、`refreshMillis`、`metrics`、`signals`，以及 `client` 或 `server` 专属对象；字段类型稳定；数值为 JSON number | 客户端快照含全部本地映射与 link；服务端快照含权限、会话、绑定；两端字段可被固定 schema 测试校验 |
| R10.5 脱敏 | 快照不得包含凭据明文、token、私钥、证书、`credentialFile`/`identityFile`/`trustedPublicKeyFile` 路径 | 用随机 token 启动两端，快照与静态资源中均搜索不到该 token 或路径 |
| R10.6 采样与推送 | 发布器按 `refreshMillis` 在独立线程采样；同一时刻最多一个采样在途；快照构建通过各连接 EventLoop 投递，不直接跨线程读取连接状态；SSE 首帧立即发送，之后每次采样推送；慢客户端只保留最新快照 | 连续采样不重叠；SSE 收到 `hello` 与至少两次 `snapshot`；页面在 2×`refreshMillis` 内更新 |
| R10.7 性能 | 快照缓存供所有轮询与 SSE 客户端共享；HTTP 线程不阻塞 EventLoop；响应支持 gzip；静态资源启动时读入内存 | 单进程 20 个并发轮询 + 2 个 SSE 客户端持续 10 s，EventLoop 心跳/转发用例不退化；无重复全量构建 |
| R10.8 页面 | 深色控制台风格，展示汇总指标、TCP/UDP 累计流量曲线、映射/绑定表、连接/会话卡片、告警信号；角色自适应；响应式；`prefers-reduced-motion` 下关闭动画；无外网字体/脚本 | 页面可直接打开；360 px 宽可用；无控制台错误；元素有可读标签与焦点样式 |

## 3. 进程内架构

```text
Main
  ├─ Settings.Panel (可选)
  ├─ PanelSource (ClientPanelSource | ServerPanelSource)
  └─ PanelServer
       ├─ HttpServer (JDK, 独立 daemon 线程池)
       ├─ PanelPublisher (单线程定时采样 + 缓存 + 版本号)
       └─ 静态资源 (classpath:panel/*)

PanelSource.snapshot()
  ├─ client: ClientPool → 每个 ClientSession 投递到自身 EventLoop 取 Snapshot
  └─ server: SessionRegistry / BindingRegistry → 每个 ServerSession 投递到连接 EventLoop 取 Snapshot
```

- `panel` 包只依赖 `bootstrap`、`client`、`server` 的公开快照方法；会话与转发层不依赖
  `panel`。
- `PanelPublisher` 持有唯一最新快照（不可变 JSON 字节数组）和单调版本号。轮询与 SSE
  读取缓存；仅当缓存缺失或过期时触发一次单飞采样。
- 连接状态仍只在所属 EventLoop 修改。快照读取通过 `EventLoop.execute` 投递并等待结果
  （最长 1 s，超时以 `unknown` 降级），HTTP 线程不触碰会话字段。
- 面板关闭时先停止发布器与 HTTP 服务器，再关闭隧道；面板线程全部为 daemon。

## 4. HTTP 接口

统一前缀 `/api`。响应均为 UTF-8 JSON（SSE 为 `text/event-stream`）。

| 方法 | 路径 | 状态码 | 说明 |
| --- | --- | --- | --- |
| GET | `/` | 200 | 页面外壳 `text/html` |
| GET | `/app.js` | 200 | 脚本 `text/javascript` |
| GET | `/style.css` | 200 | 样式 `text/css` |
| GET | `/favicon.svg` | 200 | 图标 `image/svg+xml` |
| GET | `/api/health` | 200 | `{"status":"ok","role":"client\|server","uptimeMillis":n}` |
| GET | `/api/snapshot` | 200 | 第 5 节快照 |
| GET | `/api/events` | 200 | SSE；`event: hello` 后持续 `event: snapshot` |
| 其他 GET | `/api/*` | 404 | `{"error":"not_found"}` |
| 非 GET | 任意 | 405 | `Allow: GET` |

**认证。** 配置 `tokenFile` 后，所有路由（含静态资源）要求凭证，按以下顺序查找：
`X-Panel-Token` 请求头、`Authorization: Bearer <token>`、查询参数 `token`。比较使用
`MessageDigest.isEqual`。失败返回 401 JSON；不返回 `WWW-Authenticate`。带 token 打开
`/` 成功时下发 `panel_token` HttpOnly、`SameSite=Strict` Cookie，使页面内的静态资源和
EventSource 不必把 token 暴露在 URL 或脚本里；后续请求也接受该 Cookie。

**缓存与压缩。**

- `/api/*`：`Cache-Control: no-store`，`Pragma: no-cache`。
- 静态资源：`Cache-Control: public, max-age=86400`，`ETag: "<sha256 前 16 位>"`；
  `If-None-Match` 命中返回 304 且无响应体。
- 文本响应超过 512 B 且 `Accept-Encoding` 含 `gzip` 时压缩，附
  `Content-Encoding: gzip` 与 `Vary: Accept-Encoding`。

**SSE 格式。** 每条消息以 `event: <name>\ndata: <json>\n\n` 编码；`hello` 数据含
`role`、`refreshMillis`、`revision`；`snapshot` 数据为完整快照 JSON。服务端每
`refreshMillis` 写一次；写失败或客户端断开即注销；最多 16 个并发 SSE 客户端，超出
返回 503。

## 5. 快照模式

顶层（两端共有）：

```json
{
  "role": "client",
  "version": "2.0",
  "transport": "quic",
  "startedAt": 1765730000000,
  "uptimeMillis": 123456,
  "sampledAt": 1765730123456,
  "refreshMillis": 1000,
  "metrics": {"links": 2, "active.tcp": 3},
  "signals": [{"key": "error.AUTH", "count": 1}]
}
```

`metrics` 是进程级单调/瞬时计数的完整表。`signals` 只挑出拒绝、丢包、暂停、关闭原因
等非零类键，按计数降序、键名升序排列，最多 12 条；以 `.` 结尾或值为 0 的键不入选。

**client 对象**

```json
{
  "clientId": "office",
  "endpoint": "tunnel.example.com:7443",
  "connections": 2,
  "ioThreads": 2,
  "limits": {"tcp": 64, "udp": 64, "opening": 32, "tcpBudget": 16777216,
             "tcpChunk": 16384, "maxDatagram": 1350},
  "mappings": [{"id":"website","protocol":"tcp","remotePort":18080,
                "localAddress":"127.0.0.1:8080"}],
  "links": [{
    "link": 0, "state": "READY", "sessionId": "…", "generation": 3,
    "attempts": 0, "draining": false, "datagramLimit": 1350,
    "eventLoop": "…", "activeTcp": 1, "activeUdp": 0, "opening": 0,
    "muxes": 1, "tcpBytes": 16384, "udpPackets": 0, "udpBytes": 0
  }],
  "totals": {"ready": 2, "activeTcp": 3, "activeUdp": 1, "opening": 0, "muxes": 4}
}
```

**server 对象**

```json
{
  "listen": "0.0.0.0:7443",
  "bindAddress": "0.0.0.0",
  "ioThreads": 1,
  "limits": {"sessionsPerClient": 2, "maxClients": 32, "tcp": 64, "udp": 64,
             "opening": 32, "maxDatagram": 1350},
  "permissions": [{"clientId":"office","protocols":["tcp","udp"],
                   "ports":["18080","1053-1054"]}],
  "sessions": [{
    "sessionId": "…", "clientId": "office", "state": "READY",
    "eventLoop": "…", "draining": false, "datagramLimit": 1350,
    "activeTcp": 1, "activeUdp": 2, "opening": 0, "flows": 3,
    "tcpBytes": 16384, "udpPackets": 2, "udpBytes": 2048
  }],
  "bindings": [{
    "key": "tcp:18080", "mappingId": "website", "protocol": "tcp",
    "port": 18080, "clientId": "office", "published": true,
    "closing": false, "members": 2, "visitors": 1, "udpVisitors": 0
  }],
  "totals": {"sessions": 2, "bindings": 2, "activeTcp": 3, "activeUdp": 2,
             "opening": 0, "visitors": 1, "udpVisitors": 0}
}
```

- `state`：客户端取 `DISCONNECTED/CONNECTING/AUTHENTICATING/REGISTERING/READY/BACKOFF/
  STOPPED/FAILED`；服务端取 `AUTHENTICATING/REGISTERING/READY/DRAINING/CLOSED`。
- 事件循环名取 Netty `EventLoop.toString()`，仅用于排障，不参与路由。
- `localAddress` 只出现在客户端；服务端权限只输出协议与端口段，不输出凭据路径。
- 累计流量来自 `metrics["total.bytes"]`、`total.tcp.bytes`、`total.udp.bytes`；这些键
  在 TCP 读完成和 UDP 准入处按实际载荷累加，只增不减。累计键使用 `LongAdder` 分片
  更新，采样时再汇总，数据面不进入 `Metrics` 的同步区。

## 6. 配置

```yaml
panel:
  listen: 127.0.0.1:9090     # 默认 127.0.0.1:9090（仅本机）
  tokenFile: ./panel.token   # 可选；非回环监听时必填
  refreshMillis: 1000        # 250–60000
```

同一主机同时运行客户端与服务端时，为两者配置不同端口（示例：服务端 9090、客户端
9091）。配置了 `tokenFile` 时用 `http://127.0.0.1:9091/?token=<token>` 首次打开。

## 7. 前端

- 单页、零依赖：`index.html` + `style.css` + `app.js`，全部由 classpath 提供。
- 深色“控制台”视觉：石墨背景、青绿主色、琥珀警示、等宽数字；网格纹理与柔和辉光；
  卡片入场、数值滚动、状态呼吸灯、曲线平滑更新。
- 图表使用 Canvas 2D 手绘，按 `devicePixelRatio` 缩放；保留最近 120 个采样；TCP 与
  UDP 累计字节差分得到每秒速率；标签页隐藏或 `prefers-reduced-motion` 时停止动画。
- 数据更新：优先 `EventSource('/api/events')`；错误后指数退避重连，连续失败切换到
  `setTimeout` 轮询 `/api/snapshot`。所有 DOM 更新只在值变化时写入。
- 角色自适应：客户端显示“本地映射 / 连接”；服务端显示“权限 / 端口绑定 / 会话”。
- 可访问性：语义化标题与表格、`aria-live="polite"` 仅用于状态摘要、可见焦点环、
  颜色对比满足 WCAG AA、360 px 宽度无横向滚动。

## 8. 测试与验收（T10）

| 层 | 用例 |
| --- | --- |
| 单元 `PanelTest` | 配置默认值/范围/非回环无 token 拒绝；健康与快照 schema；401/405/404；静态资源与 ETag/304；gzip；SSE 首帧与两次快照；脱敏断言；停止后端口释放 |
| 单元 `UnitTest` | `Settings` 解析 `panel.listen/tokenFile/refreshMillis`；snapshot 值类型的计数与排序辅助函数 |
| 全链路 `e2e.py` + `scripts/panel.py` | QUIC 与 TCP 传输各跑一次：客户端/服务端面板均启动；快照含正确角色、映射、会话、绑定；token 保护；SSE 更新；页面与脚本可加载；快照中无凭据 |
| 回归 | `test.ps1` 全绿；隧道原有 R01–R09 用例不受影响 |

验收记录写入 `evidence/verification.md`，原始快照保存为 `evidence/panel-client-sample.json`
与 `evidence/panel-server-sample.json`。

## 9. 本地客户端启动面板（Launcher，扩展）

独立的本地配置入口 `Main launcher [launcher.yml]` 不依赖已运行客户端进程，默认监听
`127.0.0.1:9090`，工作目录默认 `./runtime/launcher`。`launcher.yml` 支持 `listen`、
`tokenFile`（非回环监听必填）与 `workDir`。页面经 `GET /api/schema` 获取并由服务端定义
`Settings.Client` 的全部字段、默认值、必填标记与范围：`transport`、`server.*`、
`mappings[]`、`filters.log`、`limits.*`、`panel.*`。公钥、凭据和面板令牌可通过
`POST /api/import` 导入到工作目录。`POST /api/save` 与 `POST /api/start` 先保存表单草稿，
再按 `Settings.Client` 校验并生成工作目录下的 `client.yml`；`/api/start` 随后以子进程方式
启动 `Main client client.yml`。`POST /api/stop` 停止子进程，`GET /api/status` 返回运行状态、
PID、客户端状态、日志尾部与客户端内置面板地址。该面板只面向本机，复用与只读面板相同的
令牌认证、Cookie、安全响应头与同源 POST 校验，不改变既有只读面板的路由与只读约束。

## 10. 本地服务端启动面板（Server Launcher，扩展）

独立的本地配置入口 `Main launcher-server [launcher.yml]` 与客户端启动器共用页面、API 与鉴权，
仅角色与配置草稿不同：默认监听 `127.0.0.1:9092`，工作目录 `./runtime/server-launcher`，
`launcher.yml` 仍支持 `listen`、`tokenFile`、`workDir`。`GET /api/schema` 返回
`role="server"` 及由 `Settings.Server` 定义的字段、默认值、必填标记与范围：`transport`、
`listen / bindAddress / identityFile`、`clients[]`（`clientId`、`credentialFile`、
`protocols`、`ports`）、`limits.*`、`filters.log`、`panel.enabled / listen / tokenFile /
refreshMillis`。`clients[]` 至少 1 条，列表在保存时归一化为 `clients.<clientId>` 映射；
关闭 `panel.enabled` 时不写出 `panel` 段。

`POST /api/import` 在服务端角色下支持 `identity`（前端将 PKCS#12 文件转为 base64，后端解码、
校验可读并写入工作目录 `identity.p12`）、`credential`（默认 `client.token`；可附带
`fileName`，如按 clientId 写入 `<clientId>.token`）与 `panelToken`（`panel.token`）。`POST /api/save` 与 `POST /api/start` 先保存表单草稿，再按
`Settings.Server` 校验并生成 `server.yml`；`/api/start` 以子进程方式启动
`Main server server.yml`。`POST /api/stop` 停止子进程，`GET /api/status` 额外返回
`role="server"`、`serverState`（通用 `state` 字段同时存在）与服务端内置 Observatory 面板地址。
`GET /api/health` 对服务端启动器返回 `role="server-launcher"`；客户端启动器保持
`role="launcher"`。该面板仅面向本机，复用令牌认证、Cookie、安全响应头、同源 POST 校验与静态资源缓存。

## 11. 一键部署与本机管理台（Ops Launcher，扩展）

入口 `Main ops [ops.yml]`（脚本 `scripts/oneclick.ps1`）默认监听 `127.0.0.1:9094`，工作目录
`./runtime/ops`，`ops.yml` 同样支持 `listen`、`tokenFile`、`workDir`。页面在同一表单中维护：
`ssh.host / port / user / identityFile / remoteDir / javaOptions`、客户端全部配置与 `mappings[]`、
服务端全部配置与 `clients[]`；客户端与服务端 `panel` 组不展示，`POST /api/save` 强制关闭两端观测面板，
生成的 `client.yml`、`server.yml` 不包含 `panel` 段。客户端公钥由服务端身份文件自动导出到工作目录
`server-public.pem`，无需手工 `public-key`。

`POST /api/save` 分别调用 `Settings.Client` / `Settings.Server` 同源校验规则，并额外检查两端对齐：
`transport`、`maxDatagram` 一致，`connections <= sessionsPerClient`，`clientId` 在服务端授权中存在，
映射协议/端口在对应权限内，客户端与服务端凭据内容一致；服务端身份与凭据文件必须位于工作目录内且使用
相对路径，便于按远端 `config/` 目录镜像上传。

保存/启动前自动准备敏感文件（`ensureLocalSecrets`）：`ssh.identityFile` 本地不存在时依次尝试
`~/.ssh/id_ed25519`、`~/.ssh/id_rsa`、`~/.ssh/id_ecdsa`；服务端身份文件本地缺失时先通过 SSH `scp`
读取远端 `<remoteDir>/config/<identityFile>`，远端也不存在则用 JDK `keytool` 生成 EC PKCS#12 身份并
导出 `server-public.pem`；客户端与服务端凭据文件通过同一客户端授权配对，优先复用已有本地文件，其次读取
远端 `<remoteDir>/config/<credentialFile>`，都缺失时用 `SecureRandom` 生成随机令牌并同步写入两端文件。
远端读取失败静默回退到本地生成，不阻塞离线保存。仍保留 `POST /api/import` 作为手工替换入口：
`identity`（base64 PKCS#12，写入 `identity.p12` 并导出 `server-public.pem`）、`sshKey`（OpenSSH
私钥，写入 `ssh-key.pem`）、`credential`（默认写入 `client.token`，带 `fileName` 时写入 `<name>.token`）。

`POST /api/start` 依次：保存并生成 `client.yml`/`server.yml`；通过本机 OpenSSH `ssh`/`scp`
（`BatchMode=yes`、`StrictHostKeyChecking=accept-new`、`ConnectTimeout=10`）创建远端目录，上传
`build/classes`、`lib`、`config/server.yml`、身份/凭据文件与 `tunnelctl.sh`；远端执行
`tunnelctl.sh restart`（`nohup java ... Main server config/server.yml`，PID 写 `server.pid`，日志写
`server.log`）并等待 `server=LISTENING`；最后停止旧的本地客户端子进程并启动新的
`Main client client.yml`。`POST /api/stop` 停止本地客户端并执行远端 `tunnelctl.sh stop`。
`GET /api/status` 返回合并状态 `SERVER=<state> · CLIENT=<state>`、本地客户端状态/日志与远端最近一次
部署输出；`GET /api/health` 返回 `role="ops-launcher"`。该模式不启动本地或远端观测面板，仍复用
Launcher 的令牌/Cookie 鉴权、安全响应头、同源校验与静态资源缓存。
