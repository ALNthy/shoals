# 协议支持矩阵（BEP 与扩展）

> 对应 `docs/plan.md` §6 M35 任务单。✅ 实现并测试；🟡 部分实现（见备注）；❌ 不实现/范围外；「已知限制」列引用 README「已知限制（M11–M35）」与 [`security.md`](security.md)。

## 1. BitTorrent 核心与扩展

| 协议 | 内容 | 状态 | 备注 / 已知限制 |
|---|---|---|---|
| BEP 3 | 核心协议：握手、消息帧、bitfield/have/request/piece/cancel/choke/unchoke/interested/not_interested、`.torrent` | ✅ | 单条消息 ≤ 1 MiB（`MAX_MESSAGE_SIZE`）；严格校验块长度/索引 |
| BEP 23 | Compact peer lists（tracker 响应 `peers` 6 字节紧凑格式） | ✅ | 同时支持 `peers` 列表格式与 `peers6`（IPv6 18 字节紧凑） |
| BEP 27 | Private torrent（`private = 1`） | 🟡 | 解析并展示 `private` 字段，但**不据此禁用 DHT/PEX/LSD**（已知限制） |
| BEP 5 | DHT（Kademlia，`get_peers`/`announce_peer`/`ping`/`find_node`） | ✅ | 仅 IPv4（BEP 32 IPv6 DHT 不做）；简化实现（每 torrent/每任务独立 DHT 节点、不持久化路由表）；并行 XOR 距离迭代查找（每批 ≤16 节点、≤64 节点、请求超时 1 s）；`btd serve` 默认启用 DHT |
| BEP 6 | Fast 扩展 | 🟡 | 握手声明 fast 位；`HaveAll`/`HaveNone` 替代 bitfield；`RejectRequest` 退避重排；`SuggestPiece`/`AllowedFast` 仅解码忽略 |
| BEP 9 | `ut_metadata`（magnet 元数据交换） | ✅ | 16 KiB 分片；拼接后 SHA-1（v1）/SHA-256（v2）校验；`metadata_size` 上限 10 MiB；v2/hybrid 额外经 BEP 52 `hash request` 拉取 piece 层 |
| BEP 10 | 扩展协议（扩展握手 `m`/`metadata_size`/`v`） | ✅ | `ut_metadata`（id 1）与 `ut_pex`（id 2） |
| BEP 11 | PEX（`ut_pex`） | ✅ | 仅 IPv4；出站默认发送扩展握手并每 60s 推送已知候选（排除对端自身） |
| BEP 12 | 多 tracker 层级（`announce-list`） | ✅ | 层内顺序轮换；独立指数退避（30s 起，上限 30min）；`--tracker` 每项追加为新层 |
| BEP 14 | LSD（本地服务发现，SSDP over 组播） | ✅ | 默认关闭（`--lsd`）；未发 `ssdp:byebye` 下线通告；组播 6771 未设 `SO_REUSEADDR` |
| BEP 15 | UDP tracker 协议 | ✅ | HTTP(S) 与 `udp://` tracker 均支持；UDP tracker 重试 3 次；启用 SOCKS5 时跳过 `udp://` |
| BEP 19 | Web seed（`url-list`，HTTP(S) Range） | ✅ | 与 peer 共享 picker/校验不变量；多源轮换/失败退避（200ms 起、5s 封顶、3 次失败禁用）；仅 http/https |
| BEP 20 | Peer ID 约定（`-XX0000-`） | ✅ | 客户端标识使用 `-BT0001-` 风格随机 peer_id（每次会话一次性随机） |
| BEP 29 | uTP（UDP 传输，LEDBAT） | ✅ | 仅 IPv4；`--utp` 开启（默认关闭）；出站优先 uTP、失败回退 TCP；SOCKS5 模式下仅 TCP；固定 MTU 1200；无 CUBIC/AES 扩展；`btd serve` 共享监听未接入 uTP |
| BEP 47 | Padding 文件（`attr: p`） | ✅ | 自动跳过不写盘、不进文件列表；hybrid 进度分母含 padding 字节 |
| BEP 52 | v2 / hybrid torrent | ✅ | 纯 v2（`meta version = 2`、`file tree`、`piece layers`、16 KiB 块 SHA-256 Merkle）与 hybrid（走 v1 层并双校验）；BEP 52 hash 消息仅最小子集（只请求 piece 层、`proof layers = 0`、≤512 分块）；hybrid 仅给 `btmh` 的 magnet 需同时给 `btih`；DHT/tracker/serve 路由使用 20 字节截断 hash |
| — | tracker `scrape`、IPv6 tracker 之外的 HTTPS 客户端证书、BEP 32 IPv6 DHT、BEP 7（IPv6 tracker 扩展）、BEP 16/17/18 等 | ❌ | 不在 v1.0 范围 |
| — | 协议加密（MSE/PE，非 BEP 编号） | ✅ | RC4 模式；出站策略 `--encrypt disabled/enabled/forced`；入站始终同时接受明文与加密；不实现 AES 模式；768 位 DH 纯 Rust 实现；未与 libtorrent 实测 |
| — | SOCKS5 代理（RFC 1928 / RFC 1929） | ✅ | 仅 TCP CONNECT（无 UDP ASSOCIATE/BIND）；HTTP 使用 `socks5h://` 代理解析域名；DHT 直连不经代理 |
| — | NAT-PMP / UPnP IGD 端口映射 | ✅ | `--portmap`；TCP；NAT-PMP 不做外部地址查询；UPnP 为简化实现（IPv4 IGD、字符串 XML），未在真实路由器验证 |
| — | IPv6 | ✅ | 入站默认双栈（无 IPv6 环境回退 `0.0.0.0`）；出站可拨号 IPv6 tracker/DHT/peer 候选；`--ipv4-only` 关闭；DHT 与 PEX 仅 IPv4 |
| — | 断点缓存（fastresume 文件快照 + 位图） | ✅ | 文件大小/mtime 未变时跳过全量重校验；位于 `<out>/.shoals-resume-<info_hash>.state` 或 `<state-dir>/fastresume/` |
| — | HTTP(S) tracker announce 参数 | ✅ | `info_hash`/`peer_id`/`port`/`uploaded`/`downloaded`/`left`/`compact=1`/`event`/`numwant`/`ip`（`--announce-ip`） |

## 2. CLI / 守护进程 / API 层面

| 能力 | 状态 | 说明 |
|---|---|---|
| REST `/api/v1` + SSE | ✅ | 见 [`api.md`](api.md)；版本前缀 `/api/v1`，兼容变更规则见 §2 |
| 远程访问鉴权（令牌 + Cookie + Bearer/query） | ✅ | 见 README「安全与远程访问」与 [`security.md`](security.md)；单令牌、无多用户/会话/登出 |
| 每 IP 限流（120 突发 / 60 rps） | ✅ | 无 IP 白名单/自动封禁 |
| 磁力链接添加（`ut_metadata`，tracker + DHT + 并行拉取） | ✅ | `btd serve` 链接添加与 `btd download` 均支持；v2-only 磁力不经 DHT |
| Web seed、MSE、uTP、DHT、LSD、端口映射的守护进程开关 | 🟡 | `btd serve` 暴露 `--encrypt`、`--dht-bootstrap`、`--no-dht`、`--socks5*`、`--ipv4-only`、`--announce-*`；未暴露 `--lsd`/`--portmap`/`--utp`（下载沿用 torrent `url-list`，无开关） |

## 3. 范围外（v1.0 不做）

- BEP 32（IPv6 DHT）、BEP 7（IPv6 tracker 请求扩展）、BEP 16/17/18（HTTPS/UDP tracker 扩展）、BEP 38（本地 peer 发现扩展）、BEP 40/41/42（PEX/私有元数据扩展）、BEP 44（DHT 存储）、BEP 51（分段下载）等。
- 桌面端/移动端、多用户/账号、插件系统、WebTorrent（WebRTC）、IPv6 uTP、AES MSE、uTP CUBIC/AES 扩展、tracker scrape。

> 更详细的已知限制清单见 README「已知限制（M11–M35）」与 `docs/security.md` §6；互操作验证状态见 [`interop.md`](interop.md)。
