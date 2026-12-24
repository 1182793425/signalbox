# signalbox

[oneTable](https://github.com/1182793425/oneTable) 配套的轻量 Rust 信令与 STUN 服务器。不转发业务流量，仅负责身份鉴权、房间大厅、P2P 候选交换、中继节点选举与 NAT 探测。

基于 `axum`、`tokio`、`rusqlite`（内嵌 SQLite WAL）、`argon2`、`jsonwebtoken` 构建。

---

## 模块结构

- `crates/protocol`（`signalbox-protocol`）— 共享协议类型（身份、候选地址、网络提示、HTTP/WS 信令消息）。
- `apps/server`（`signalbox-server`）— 独立运行的 HTTP + WebSocket + UDP STUN 单二进制服务端。

---

## 环境要求

- Rust 工具链（`stable`，1.80+）
- 无需安装外部数据库（SQLite 已内置编译）

---

## 快速启动

```bash
cp apps/server/.env.example apps/server/.env
# 生产环境请务必设置高强度随机 JWT_SECRET

cargo run --release -p signalbox-server
```

默认监听：`0.0.0.0:8090`（同端口同时提供 HTTP/WS 与 UDP RFC 5389 STUN 服务）。

在 [oneTable](https://github.com/1182793425/oneTable) 设置中将「信令服务器地址」指向 `http://<服务器IP>:8090`（或反代后的 `https://...`）即可。

### 环境变量

| 变量 | 默认值 | 说明 |
| :--- | :--- | :--- |
| `BIND_ADDR` | `0.0.0.0:8090` | HTTP / WebSocket / UDP STUN 监听地址 |
| `DB_PATH` | `./data/signalbox.db` | SQLite 数据库文件路径 |
| `JWT_SECRET` | 随机临时密钥 | JWT 签名密钥（生产环境必须固定） |
| `JWT_TTL_DAYS` | `30` | JWT 有效期（天，`1..=365`） |
| `SIGNALBOX_ACCESS_KEY` | 空（不启用） | 可选服务器访问口令；启用后 `/api/rooms` 与 `/ws/signal` 需携带 `X-Access-Key` 或 `?access_key=` |

---

## HTTP API

响应统一封装：

```json
{ "ok": true, "data": ... }
{ "ok": false, "error": { "code": "...", "message": "..." } }
```

需鉴权接口携带请求头 `Authorization: Bearer <token>`。

| Method | Path | 鉴权 | 说明 |
| :--- | :--- | :---: | :--- |
| `GET` | `/health` | 否 | 服务健康检查 |
| `GET` | `/api/rooms` | 否 | 获取当前在线房间大厅列表（仅元数据） |
| `POST` | `/api/auth/register` | 否 | 注册账号（`username`、`password`、可选 `display_name`） |
| `POST` | `/api/auth/login` | 否 | 登录，递增 `token_version` 并踢下线旧 WS 会话 |
| `GET` | `/api/auth/me` | 是 | 返回当前登录用户信息 |
| `POST` | `/api/auth/logout` | 是 | 递增 `token_version` 并断开当前 WS 会话 |
| `GET` | `/api/friends` | 是 | 好友列表（含 `online` 与 `current_room_id`） |
| `GET` | `/api/friends/requests` | 是 | 待处理的好友申请列表 |
| `POST` | `/api/friends/request` | 是 | 按 `username` 发送好友申请（双向申请自动通过） |
| `POST` | `/api/friends/requests/:id/accept` | 是 | 同意好友申请 |
| `POST` | `/api/friends/requests/:id/reject` | 是 | 拒绝或撤回好友申请 |
| `DELETE` | `/api/friends/:friend_id` | 是 | 删除好友关系 |

---

## WebSocket 信令协议

接入地址：`GET /ws/signal?token=<jwt>`（也支持免登录游客接入参数），消息为带 `"type"` 字段（`snake_case`）的 JSON。

### Client → Server

| `type` | 字段 | 说明 |
| :--- | :--- | :--- |
| `ping` | — | 心跳保活 |
| `create_room` | `name`, `password?`, `hidden?`, `public_key`, `network?` | 创建房间并分配 `10.88.0.x`（`hidden: true` 不显示在大厅） |
| `join_room` | `room_id`, `password?`, `public_key`, `network?` | 加入房间 |
| `leave_room` | — | 离开当前房间 |
| `update_candidates` | `candidates[]`, `network?` | 广播 ICE/UDP 候选地址并重算中继节点 |
| `relay_signal` | `to_peer_id`, `payload` | 向同房间成员透传信令 JSON |
| `set_manual_relay` | `peer_id?` | 房主手动指定或清除中继节点 |
| `update_room_password` | `password?` | 房主修改或清除房间密码 |
| `invite_friend` | `friend_id` | 向在线好友发送房间邀请 |
| `kick_member` | `peer_id` | 房主踢出指定成员 |

### Server → Client

| `type` | 说明 |
| :--- | :--- |
| `pong` | 心跳响应 |
| `welcome` | 连接建立后下发当前用户元数据 |
| `error` | `{ code, message }`；`SESSION_REVOKED` / `SESSION_REPLACED` / `LOGGED_OUT` 时断开 |
| `friend_presence` | 好友上线/离线或房间变化通知 |
| `room_joined` / `room_left` | 进房（含 `self_peer` 与 `peers[]`）/ 离房确认 |
| `peer_joined` / `peer_left` | 房间成员进出通知 |
| `peer_candidates_updated` | 成员候选地址与网络类型更新 |
| `signal_forwarded` | 来自 `from_peer_id` 的转发信令 |
| `relay_changed` | 当前中继节点与手动标记更新 |
| `room_invite` | 收到好友房间邀请 |
| `kicked` | 被房主移出房间通知 |

---

## 部署说明

- **防火墙放行**：需同时放行 `BIND_ADDR` 对应的 **TCP（HTTP/WS）** 与 **UDP（内置 STUN）** 端口；生产环境建议在 Nginx / Caddy 后开启 TLS（`HTTPS` / `WSS`）。
- **僵尸房自动清理**：服务端每 `10s` 发送 WS Ping，超过 `35s` 无响应自动断开并回收成员与空房间。
- **虚拟 IP 池**：按房间自动分配 `10.88.0.2..=10.88.0.254` 最小空闲地址，离房/断线立即释放。
- **中继节点选举**：优先从 `allow_relay: true` 成员中按 `nat_type`（`open` > `full_cone` > `restricted` > `unknown` > `symmetric`）、IPv6 可用性与上报带宽自动选优；房主手动指定优先级最高。

---

## 开源协议

[MIT License](LICENSE)
