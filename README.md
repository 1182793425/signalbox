# signalbox

Lightweight Rust signaling server providing authentication, peer relationship management, presence tracking, session signaling, and relay election. No business payload is relayed through the server.

Built with `axum`, `tokio`, `rusqlite` (bundled SQLite, WAL mode), `argon2`, and `jsonwebtoken`.

---

## Components

- `crates/protocol` (`signalbox-protocol`) — Shared Rust types for identities, candidate addresses, network hints, API envelopes, and WebSocket signaling messages.
- `apps/server` (`signalbox-server`) — Standalone HTTP + WebSocket server binary.

```text
signalbox/
├── Cargo.toml
├── crates/protocol/
│   └── src/lib.rs
└── apps/server/
    ├── .env.example
    └── src/
        ├── main.rs
        ├── config.rs
        ├── db.rs
        ├── auth.rs
        ├── error.rs
        ├── state.rs
        └── routes/
            ├── auth.rs
            ├── friends.rs
            ├── rooms.rs
            └── ws.rs
```

---

## Requirements

- Rust toolchain (`stable`, 1.80+)
- No external database or runtime required (SQLite is bundled)

---

## Quick Start

```bash
cp apps/server/.env.example apps/server/.env
# Set a strong random JWT_SECRET for production

cargo run --release -p signalbox-server
```

Default listen address: `http://0.0.0.0:8090`

### Environment Variables

| Variable | Default | Description |
| :--- | :--- | :--- |
| `BIND_ADDR` | `0.0.0.0:8090` | HTTP/WS listen address |
| `DB_PATH` | `./data/signalbox.db` | SQLite database file path |
| `JWT_SECRET` | random ephemeral value | HMAC secret for signing JWTs |
| `JWT_TTL_DAYS` | `30` | JWT expiration duration in days (`1..=365`) |

---

## HTTP API

Responses use the envelope:

```json
{ "ok": true, "data": ... }
{ "ok": false, "error": { "code": "...", "message": "..." } }
```

Authenticated endpoints require `Authorization: Bearer <token>`.

| Method | Path | Auth | Description |
| :--- | :--- | :---: | :--- |
| `GET` | `/health` | No | Service health check |
| `POST` | `/api/auth/register` | No | Create account (`username`, `password`, optional `display_name`) |
| `POST` | `/api/auth/login` | No | Authenticate, increment `token_version`, revoke previous WS session |
| `GET` | `/api/auth/me` | Yes | Return current authenticated user |
| `POST` | `/api/auth/logout` | Yes | Increment `token_version` and disconnect active WS session |
| `GET` | `/api/friends` | Yes | List accepted peers with `online` and `current_room_id` |
| `GET` | `/api/friends/requests` | Yes | List pending incoming and outgoing requests |
| `POST` | `/api/friends/request` | Yes | Create request by `username` (auto-accepts reciprocal pending request) |
| `POST` | `/api/friends/requests/:id/accept` | Yes | Accept pending incoming request |
| `POST` | `/api/friends/requests/:id/reject` | Yes | Reject incoming or cancel outgoing pending request |
| `DELETE` | `/api/friends/:friend_id` | Yes | Delete existing peer relationship |
| `GET` | `/api/rooms` | Yes | List active signaling sessions (metadata only) |

---

## WebSocket Signaling Protocol

Endpoint: `GET /ws/signal?token=<jwt>`

Messages are JSON-encoded with `"type"` as the discriminator (`snake_case`).

### Client → Server

| `type` | Fields | Description |
| :--- | :--- | :--- |
| `ping` | — | Keepalive ping |
| `create_room` | `name`, `password?`, `public_key`, `network?` | Create session and allocate `10.88.0.x` |
| `join_room` | `room_id`, `password?`, `public_key`, `network?` | Join existing session |
| `leave_room` | — | Leave current session |
| `update_candidates` | `candidates[]`, `network?` | Broadcast updated ICE/UDP candidates and re-evaluate relay |
| `relay_signal` | `to_peer_id`, `payload` | Forward opaque JSON signaling payload to a peer in the same session |
| `set_manual_relay` | `peer_id?` | Pin or clear manual relay node (host only) |
| `invite_friend` | `friend_id` | Send session invite to an online linked peer |
| `kick_member` | `peer_id` | Remove member from current session (host only) |

### Server → Client

| `type` | Description |
| :--- | :--- |
| `pong` | Response to `ping` |
| `welcome` | Sent on connection with current user metadata |
| `error` | `{ code, message }`; disconnects on `SESSION_REVOKED`, `SESSION_REPLACED`, `LOGGED_OUT` |
| `friend_presence` | Sent to linked peers when `online` or `current_room_id` changes |
| `room_joined` | Session summary, allocated `self_peer`, and current `peers[]` |
| `room_left` | Confirmation after leaving session |
| `peer_joined` / `peer_left` | Membership changes in current session |
| `peer_candidates_updated` | Updated candidates and `network` hint for a peer |
| `signal_forwarded` | Relayed payload from `from_peer_id` |
| `relay_changed` | Updated `relay_peer_id` and `manual` flag |
| `room_invite` | Session invitation from an online linked peer |
| `kicked` | Notification sent to a removed member |

---

## Deployment Notes

- Run behind a reverse proxy (Nginx/Caddy) with TLS (`HTTPS` / `WSS`) in production.
- Password hashing and verification run via `tokio::task::spawn_blocking` (Argon2id).
- Session virtual IP pool allocates the lowest free address in `10.88.0.2..=10.88.0.254` and releases it on leave/disconnect.
- Automatic relay election ranks peers with `allow_relay: true` by `nat_type` (`open` > `full_cone` > `restricted` > `unknown` > `symmetric`), IPv6 availability, and reported `upload_mbps`. Manual pinning overrides automatic selection until cleared or the pinned peer disconnects.
