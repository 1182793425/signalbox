# signalbox

[oneTable](https://github.com/1182793425/oneTable) 配套的轻量 Rust 信令与 STUN 服务器。不转发业务流量，仅负责房间大厅、P2P 候选交换、房主控制与 NAT 探测。

## 能做什么

- **房间与信令**：HTTP 大厅查询 + WebSocket 实时信令（建房、加密/改密、踢人、候选交换、中继节点选举）。
- **僵尸房清理**：服务端 10s 心跳探活 + 35s 超时踢除，异常断线自动回收房间残留。
- **内置 STUN**：同端口 UDP RFC 5389 STUN 服务，协助客户端探测公网映射地址与 NAT 类型。
- **零外部依赖**：内嵌 SQLite（WAL），单二进制部署。

## 怎么用

`ash
# 编译
cargo build --release -p signalbox-server

# 运行（默认监听 TCP/UDP 8090）
SIGNALBOX_BIND=0.0.0.0:8090 ./target/release/signalbox-server
`

在 [oneTable](https://github.com/1182793425/oneTable) 设置中将「信令服务器地址」指向 http://<你的服务器IP>:8090 即可。

## 依赖

[axum](https://github.com/tokio-rs/axum) · [tokio](https://github.com/tokio-rs/tokio) · [rusqlite](https://github.com/rusqlite/rusqlite)

## 协议

[MIT License](LICENSE)
