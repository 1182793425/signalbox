use axum::{
    extract::{
        ws::{Message, WebSocket, WebSocketUpgrade},
        Query, State,
    },
    http::HeaderMap,
    response::IntoResponse,
};
use futures_util::{SinkExt, StreamExt};
use signalbox_protocol::{ClientSignalMsg, ServerSignalMsg};
use serde::Deserialize;
use tokio::sync::mpsc;
use uuid::Uuid;

use crate::{
    auth::{hash_password_async, verify_password_async, verify_token_and_load_user},
    db::{self, UserRow},
    error::AppError,
    state::{AppState, LiveRoom, OnlineEntry, RoomMember},
};

#[derive(Debug, Deserialize)]
pub struct WsAuthQuery {
    pub token: Option<String>,
    pub nickname: Option<String>,
    pub access_key: Option<String>,
}

pub async fn signal_ws(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<WsAuthQuery>,
    ws: WebSocketUpgrade,
) -> Result<impl IntoResponse, AppError> {
    if let Some(expected) = state.config.access_key.as_deref() {
        let supplied = headers
            .get("x-access-key")
            .and_then(|v| v.to_str().ok())
            .or(query.access_key.as_deref())
            .unwrap_or("");
        if supplied != expected {
            return Err(AppError::unauthorized(
                "INVALID_ACCESS_KEY",
                "信令服务器访问口令无效或未提供",
            ));
        }
    }
    let user = if let Some(tok) = query.token.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        verify_token_and_load_user(&state, tok)?
    } else {
        let nick = query
            .nickname
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("Guest");
        let display_name: String = nick.chars().take(24).collect();
        let pid = format!("g-{}", Uuid::new_v4().simple());
        UserRow {
            id: pid.clone(),
            username: pid,
            display_name,
            password_hash: String::new(),
            token_version: 0,
            created_at: chrono::Utc::now().to_rfc3339(),
        }
    };
    Ok(ws.on_upgrade(move |socket| handle_socket(state, user, socket)))
}

/// Immediately notify and disconnect a user's active WebSocket (used on re-login or logout).
pub async fn kick_user_ws(state: &AppState, user_id: &str, code: &str, message: &str) {
    let old_tx = {
        let mut p = state.presence.write().await;
        p.online.remove(user_id).map(|e| e.tx)
    };
    if let Some(tx) = old_tx {
        let _ = tx.send(ServerSignalMsg::Error {
            code: code.to_string(),
            message: message.to_string(),
        });
        drop(tx);
    }
    leave_current_room(state, user_id).await;
    notify_friends_presence(state, user_id, false, None).await;
}

async fn handle_socket(state: AppState, user: UserRow, socket: WebSocket) {
    let (mut ws_tx, mut ws_rx) = socket.split();
    let (tx, mut rx) = mpsc::unbounded_channel::<ServerSignalMsg>();
    let conn_id = Uuid::new_v4().to_string();

    // If an old connection existed for the same user, notify & replace it cleanly.
    let displaced_tx = {
        let mut p = state.presence.write().await;
        p.online
            .insert(
                user.id.clone(),
                OnlineEntry {
                    conn_id: conn_id.clone(),
                    tx: tx.clone(),
                    current_room_id: None,
                },
            )
            .map(|e| e.tx)
    };
    if let Some(old_tx) = displaced_tx {
        let _ = old_tx.send(ServerSignalMsg::Error {
            code: "SESSION_REPLACED".to_string(),
            message: "连接已被新窗口替换".to_string(),
        });
        drop(old_tx);
    }

    let _ = tx.send(ServerSignalMsg::Welcome {
        user: user.to_public(),
    });
    notify_friends_presence(&state, &user.id, true, None).await;

    let writer = tokio::spawn(async move {
        let mut ping_tick = tokio::time::interval(std::time::Duration::from_secs(10));
        ping_tick.tick().await;
        loop {
            tokio::select! {
                maybe_msg = rx.recv() => {
                    let Some(msg) = maybe_msg else { break; };
                    let should_close = matches!(
                        msg,
                        ServerSignalMsg::Error { ref code, .. }
                            if code == "SESSION_REVOKED" || code == "SESSION_REPLACED" || code == "LOGGED_OUT"
                    );
                    if let Ok(text) = serde_json::to_string(&msg) {
                        if ws_tx.send(Message::Text(text.into())).await.is_err() {
                            break;
                        }
                    }
                    if should_close {
                        let _ = ws_tx.close().await;
                        break;
                    }
                }
                _ = ping_tick.tick() => {
                    if ws_tx.send(Message::Ping(Vec::new().into())).await.is_err() {
                        break;
                    }
                }
            }
        }
    });

    let idle_timeout = std::time::Duration::from_secs(35);
    loop {
        match tokio::time::timeout(idle_timeout, ws_rx.next()).await {
            Ok(Some(Ok(frame))) => match frame {
                Message::Text(raw) => match serde_json::from_str::<ClientSignalMsg>(&raw) {
                    Ok(msg) => handle_client_msg(&state, &user, msg).await,
                    Err(_) => send_error(&tx, "BAD_MESSAGE", "无法解析信令消息"),
                },
                Message::Pong(_) | Message::Ping(_) => {}
                Message::Close(_) => break,
                _ => {}
            },
            // Idle timeout (half-open/crashed client) or transport error -> disconnect & clean up room.
            _ => break,
        }
    }

    // Only clean up if this connection is still the active one for the user.
    let disconnected_room = {
        let mut p = state.presence.write().await;
        match p.online.get(&user.id) {
            Some(entry) if entry.conn_id == conn_id => {
                let removed = p.online.remove(&user.id);
                Some(removed.and_then(|e| e.current_room_id))
            }
            _ => None,
        }
    };
    if let Some(maybe_rid) = disconnected_room {
        if let Some(rid) = maybe_rid {
            leave_room_by_id(&state, &user.id, &rid).await;
        }
        notify_friends_presence(&state, &user.id, false, None).await;
    }
    writer.abort();
}

async fn handle_client_msg(state: &AppState, user: &UserRow, msg: ClientSignalMsg) {
    match msg {
        ClientSignalMsg::Ping => {
            send_to_user(state, &user.id, ServerSignalMsg::Pong).await;
        }
        ClientSignalMsg::CreateRoom {
            name,
            password,
            hidden,
            public_key,
            network,
        } => {
            let clean_name = name.trim();
            if clean_name.is_empty() || clean_name.chars().count() > 40 {
                send_error_to(state, &user.id, "INVALID_ROOM_NAME", "房间名长度需在 1～40 字").await;
                return;
            }
            let password_hash = match password.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
                Some(pw) => match hash_password_async(pw.to_string()).await {
                    Ok(h) => Some(h),
                    Err(_) => {
                        send_error_to(state, &user.id, "INTERNAL_ERROR", "创建房间失败").await;
                        return;
                    }
                },
                None => None,
            };

            leave_current_room(state, &user.id).await;

            let room_id = Uuid::new_v4().simple().to_string()[..8].to_string();
            let mut room = LiveRoom {
                id: room_id.clone(),
                name: clean_name.to_string(),
                password_hash,
                hidden,
                host_id: user.id.clone(),
                host_name: user.display_name.clone(),
                members: Default::default(),
                manual_relay_peer_id: None,
                active_relay_peer_id: None,
            };
            let Some(vip) = room.allocate_ip() else {
                send_error_to(state, &user.id, "ROOM_FULL", "房间虚拟 IP 已满").await;
                return;
            };
            let member = RoomMember {
                user_id: user.id.clone(),
                display_name: user.display_name.clone(),
                public_key,
                virtual_ip: vip,
                candidates: vec![],
                network,
            };
            let self_peer = member.to_bootstrap_peer();
            room.members.insert(user.id.clone(), member);
            room.recompute_relay();
            let summary = room.summary();

            {
                let mut p = state.presence.write().await;
                p.rooms.insert(room_id.clone(), room);
                if let Some(entry) = p.online.get_mut(&user.id) {
                    entry.current_room_id = Some(room_id.clone());
                }
            }

            send_to_user(
                state,
                &user.id,
                ServerSignalMsg::RoomJoined {
                    room: summary,
                    self_peer,
                    peers: vec![],
                },
            )
            .await;
            notify_friends_presence(state, &user.id, true, Some(room_id)).await;
        }
        ClientSignalMsg::JoinRoom {
            room_id,
            password,
            public_key,
            network,
        } => {
            leave_current_room(state, &user.id).await;

            // Verify password outside the presence write lock (Argon2 is CPU-intensive).
            let pw_hash = {
                let p = state.presence.read().await;
                let Some(room) = p.rooms.get(&room_id) else {
                    send_to_user_locked(
                        &p,
                        &user.id,
                        ServerSignalMsg::Error {
                            code: "ROOM_NOT_FOUND".to_string(),
                            message: "房间不存在或已解散".to_string(),
                        },
                    );
                    return;
                };
                room.password_hash.clone()
            };

            if let Some(hash) = pw_hash {
                // Anti-brute-force rate limit: max 5 failed password attempts per 60s per room.
                let now = std::time::Instant::now();
                let locked = {
                    let mut p = state.presence.write().await;
                    if let Some((cnt, win_start)) = p.join_failures.get(&room_id) {
                        if now.duration_since(*win_start) < std::time::Duration::from_secs(60) {
                            *cnt >= 5
                        } else {
                            p.join_failures.remove(&room_id);
                            false
                        }
                    } else {
                        false
                    }
                };
                if locked {
                    send_error_to(
                        state,
                        &user.id,
                        "RATE_LIMITED",
                        "该房间密码错误次数过多，请 60 秒后再试",
                    )
                    .await;
                    return;
                }

                let supplied = password.unwrap_or_default();
                if !verify_password_async(supplied, hash).await {
                    let mut p = state.presence.write().await;
                    let entry = p.join_failures.entry(room_id.clone()).or_insert((0, now));
                    if now.duration_since(entry.1) >= std::time::Duration::from_secs(60) {
                        *entry = (1, now);
                    } else {
                        entry.0 += 1;
                    }
                    drop(p);
                    send_error_to(state, &user.id, "WRONG_PASSWORD", "房间密码不正确").await;
                    return;
                }
            }

            let join_res = {
                let mut p = state.presence.write().await;
                let Some(room) = p.rooms.get_mut(&room_id) else {
                    send_to_user_locked(
                        &p,
                        &user.id,
                        ServerSignalMsg::Error {
                            code: "ROOM_NOT_FOUND".to_string(),
                            message: "房间不存在或已解散".to_string(),
                        },
                    );
                    return;
                };

                let Some(vip) = room.allocate_ip() else {
                    send_to_user_locked(
                        &p,
                        &user.id,
                        ServerSignalMsg::Error {
                            code: "ROOM_FULL".to_string(),
                            message: "房间人数已满（最多 253 人）".to_string(),
                        },
                    );
                    return;
                };

                let existing_peers: Vec<_> =
                    room.members.values().map(|m| m.to_bootstrap_peer()).collect();
                let other_ids: Vec<String> = room.members.keys().cloned().collect();

                let member = RoomMember {
                    user_id: user.id.clone(),
                    display_name: user.display_name.clone(),
                    public_key,
                    virtual_ip: vip,
                    candidates: vec![],
                    network,
                };
                let self_peer = member.to_bootstrap_peer();
                room.members.insert(user.id.clone(), member);
                let relay_change = room.recompute_relay();
                let summary = room.summary();

                if let Some(entry) = p.online.get_mut(&user.id) {
                    entry.current_room_id = Some(room_id.clone());
                }

                (summary, self_peer, existing_peers, other_ids, relay_change)
            };

            let (summary, self_peer, existing_peers, other_ids, relay_change) = join_res;
            send_to_user(
                state,
                &user.id,
                ServerSignalMsg::RoomJoined {
                    room: summary,
                    self_peer: self_peer.clone(),
                    peers: existing_peers,
                },
            )
            .await;

            for oid in &other_ids {
                send_to_user(
                    state,
                    oid,
                    ServerSignalMsg::PeerJoined {
                        peer: self_peer.clone(),
                    },
                )
                .await;
            }
            if let Some((relay_peer_id, manual)) = relay_change {
                broadcast_room(
                    state,
                    &room_id,
                    ServerSignalMsg::RelayChanged {
                        relay_peer_id,
                        manual,
                    },
                )
                .await;
            }
            notify_friends_presence(state, &user.id, true, Some(room_id)).await;
        }
        ClientSignalMsg::LeaveRoom => {
            leave_current_room(state, &user.id).await;
            send_to_user(state, &user.id, ServerSignalMsg::RoomLeft).await;
            notify_friends_presence(state, &user.id, true, None).await;
        }
        ClientSignalMsg::UpdateCandidates {
            candidates,
            network,
        } => {
            let notify = {
                let mut p = state.presence.write().await;
                let Some(room_id) = p.online.get(&user.id).and_then(|e| e.current_room_id.clone())
                else {
                    return;
                };
                let Some(room) = p.rooms.get_mut(&room_id) else {
                    return;
                };
                if let Some(m) = room.members.get_mut(&user.id) {
                    m.candidates = candidates.clone();
                    m.network = network.clone();
                }
                let other_ids: Vec<String> = room
                    .members
                    .keys()
                    .filter(|id| *id != &user.id)
                    .cloned()
                    .collect();
                let relay_change = room.recompute_relay();
                (room_id, other_ids, relay_change)
            };

            let (room_id, other_ids, relay_change) = notify;
            for oid in other_ids {
                send_to_user(
                    state,
                    &oid,
                    ServerSignalMsg::PeerCandidatesUpdated {
                        peer_id: user.id.clone(),
                        candidates: candidates.clone(),
                        network: network.clone(),
                    },
                )
                .await;
            }
            if let Some((relay_peer_id, manual)) = relay_change {
                broadcast_room(
                    state,
                    &room_id,
                    ServerSignalMsg::RelayChanged {
                        relay_peer_id,
                        manual,
                    },
                )
                .await;
            }
        }
        ClientSignalMsg::RelaySignal {
            to_peer_id,
            payload,
        } => {
            let allowed = {
                let p = state.presence.read().await;
                let room_id = p.online.get(&user.id).and_then(|e| e.current_room_id.as_ref());
                room_id
                    .and_then(|rid| p.rooms.get(rid))
                    .map(|r| r.members.contains_key(&to_peer_id))
                    .unwrap_or(false)
            };
            if allowed {
                send_to_user(
                    state,
                    &to_peer_id,
                    ServerSignalMsg::SignalForwarded {
                        from_peer_id: user.id.clone(),
                        payload,
                    },
                )
                .await;
            }
        }
        ClientSignalMsg::SetManualRelay { peer_id } => {
            let change = {
                let mut p = state.presence.write().await;
                let Some(room_id) = p.online.get(&user.id).and_then(|e| e.current_room_id.clone())
                else {
                    return;
                };
                let Some(room) = p.rooms.get_mut(&room_id) else {
                    return;
                };
                if room.host_id != user.id {
                    send_to_user_locked(
                        &p,
                        &user.id,
                        ServerSignalMsg::Error {
                            code: "ONLY_HOST".to_string(),
                            message: "只有房主可以手动指定中继节点".to_string(),
                        },
                    );
                    return;
                }
                room.manual_relay_peer_id = peer_id;
                let res = room.recompute_relay();
                (room_id, res)
            };

            if let (room_id, Some((relay_peer_id, manual))) = change {
                broadcast_room(
                    state,
                    &room_id,
                    ServerSignalMsg::RelayChanged {
                        relay_peer_id,
                        manual,
                    },
                )
                .await;
            }
        }
        ClientSignalMsg::InviteFriend { friend_id } => {
            let is_friend = {
                let Ok(conn) = state.db.lock() else {
                    return;
                };
                db::are_friends(&conn, &user.id, &friend_id).unwrap_or(false)
            };
            if !is_friend {
                send_error_to(state, &user.id, "NOT_FRIENDS", "只能邀请好友进入房间").await;
                return;
            }

            let summary = {
                let p = state.presence.read().await;
                let Some(room_id) = p.online.get(&user.id).and_then(|e| e.current_room_id.as_ref())
                else {
                    send_to_user_locked(
                        &p,
                        &user.id,
                        ServerSignalMsg::Error {
                            code: "NOT_IN_ROOM".to_string(),
                            message: "请先创建或加入房间".to_string(),
                        },
                    );
                    return;
                };
                if !p.online.contains_key(&friend_id) {
                    send_to_user_locked(
                        &p,
                        &user.id,
                        ServerSignalMsg::Error {
                            code: "FRIEND_OFFLINE".to_string(),
                            message: "对方当前不在线".to_string(),
                        },
                    );
                    return;
                }
                p.rooms.get(room_id).map(|r| r.summary())
            };

            if let Some(room) = summary {
                send_to_user(
                    state,
                    &friend_id,
                    ServerSignalMsg::RoomInvite {
                        room,
                        from_user: user.to_public(),
                    },
                )
                .await;
            }
        }
        ClientSignalMsg::SetRoomPassword { password } => {
            let new_hash = match password.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
                Some(pw) => match hash_password_async(pw.to_string()).await {
                    Ok(h) => Some(h),
                    Err(_) => {
                        send_error_to(state, &user.id, "INTERNAL_ERROR", "修改密码失败").await;
                        return;
                    }
                },
                None => None,
            };
            let upd = {
                let mut p = state.presence.write().await;
                let Some(room_id) = p.online.get(&user.id).and_then(|e| e.current_room_id.clone())
                else {
                    return;
                };
                let Some(room) = p.rooms.get_mut(&room_id) else {
                    return;
                };
                if room.host_id != user.id {
                    send_to_user_locked(
                        &p,
                        &user.id,
                        ServerSignalMsg::Error {
                            code: "ONLY_HOST".to_string(),
                            message: "只有房主可以修改房间密码".to_string(),
                        },
                    );
                    return;
                }
                room.password_hash = new_hash;
                Some((room_id, room.password_hash.is_some()))
            };
            if let Some((room_id, has_password)) = upd {
                broadcast_room(
                    state,
                    &room_id,
                    ServerSignalMsg::RoomPasswordUpdated { has_password },
                )
                .await;
            }
        }
        ClientSignalMsg::KickMember { peer_id } => {
            if peer_id == user.id {
                return;
            }
            let kick_info = {
                let p = state.presence.read().await;
                let Some(room_id) = p.online.get(&user.id).and_then(|e| e.current_room_id.clone())
                else {
                    return;
                };
                let Some(room) = p.rooms.get(&room_id) else {
                    return;
                };
                if room.host_id != user.id {
                    send_to_user_locked(
                        &p,
                        &user.id,
                        ServerSignalMsg::Error {
                            code: "ONLY_HOST".to_string(),
                            message: "只有房主可以移出成员".to_string(),
                        },
                    );
                    return;
                }
                if !room.members.contains_key(&peer_id) {
                    return;
                }
                Some(room_id)
            };

            if let Some(room_id) = kick_info {
                leave_current_room(state, &peer_id).await;
                send_to_user(
                    state,
                    &peer_id,
                    ServerSignalMsg::Kicked {
                        room_id,
                        reason: "你已被房主移出房间".to_string(),
                    },
                )
                .await;
                notify_friends_presence(state, &peer_id, true, None).await;
            }
        }
    }
}

async fn leave_current_room(state: &AppState, user_id: &str) {
    let rid = {
        let mut p = state.presence.write().await;
        p.online
            .get_mut(user_id)
            .and_then(|e| e.current_room_id.take())
    };
    if let Some(rid) = rid {
        leave_room_by_id(state, user_id, &rid).await;
    }
}

async fn leave_room_by_id(state: &AppState, user_id: &str, rid: &str) {
    let left_info = {
        let mut p = state.presence.write().await;
        let Some(room) = p.rooms.get_mut(rid) else {
            return;
        };
        room.members.remove(user_id);

        if room.members.is_empty() {
            p.rooms.remove(rid);
            return;
        }

        // Transfer host if host left.
        if room.host_id == user_id {
            if let Some((new_host_id, new_host)) = room.members.iter().next() {
                room.host_id = new_host_id.clone();
                room.host_name = new_host.display_name.clone();
            }
        }
        let relay_change = room.recompute_relay();
        let remaining: Vec<String> = room.members.keys().cloned().collect();
        (rid.to_string(), remaining, relay_change)
    };

    let (rid, remaining, relay_change) = left_info;
    for mid in remaining {
        send_to_user(
            state,
            &mid,
            ServerSignalMsg::PeerLeft {
                peer_id: user_id.to_string(),
            },
        )
        .await;
    }
    if let Some((relay_peer_id, manual)) = relay_change {
        broadcast_room(
            state,
            &rid,
            ServerSignalMsg::RelayChanged {
                relay_peer_id,
                manual,
            },
        )
        .await;
    }
}

async fn notify_friends_presence(
    state: &AppState,
    user_id: &str,
    online: bool,
    current_room_id: Option<String>,
) {
    let friend_ids = {
        let Ok(conn) = state.db.lock() else {
            return;
        };
        db::list_friend_ids(&conn, user_id).unwrap_or_default()
    };
    if friend_ids.is_empty() {
        return;
    }
    let p = state.presence.read().await;
    for fid in friend_ids {
        send_to_user_locked(
            &p,
            &fid,
            ServerSignalMsg::FriendPresence {
                user_id: user_id.to_string(),
                online,
                current_room_id: current_room_id.clone(),
            },
        );
    }
}

async fn broadcast_room(state: &AppState, room_id: &str, msg: ServerSignalMsg) {
    let p = state.presence.read().await;
    if let Some(room) = p.rooms.get(room_id) {
        for mid in room.members.keys() {
            send_to_user_locked(&p, mid, msg.clone());
        }
    }
}

async fn send_to_user(state: &AppState, user_id: &str, msg: ServerSignalMsg) {
    let p = state.presence.read().await;
    send_to_user_locked(&p, user_id, msg);
}

fn send_to_user_locked(p: &crate::state::PresenceState, user_id: &str, msg: ServerSignalMsg) {
    if let Some(entry) = p.online.get(user_id) {
        let _ = entry.tx.send(msg);
    }
}

async fn send_error_to(state: &AppState, user_id: &str, code: &str, message: &str) {
    send_to_user(
        state,
        user_id,
        ServerSignalMsg::Error {
            code: code.to_string(),
            message: message.to_string(),
        },
    )
    .await;
}

fn send_error(tx: &crate::state::SignalTx, code: &str, message: &str) {
    let _ = tx.send(ServerSignalMsg::Error {
        code: code.to_string(),
        message: message.to_string(),
    });
}
