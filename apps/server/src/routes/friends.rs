use axum::{
    extract::{Path, State},
    http::StatusCode,
    Json,
};
use chrono::Utc;
use signalbox_protocol::{ApiResponse, FriendItem, FriendRequestItem, PublicUser};
use rusqlite::OptionalExtension;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{
    auth::AuthUser,
    db,
    error::{ok_json, AppError},
    state::AppState,
};

#[derive(Debug, Deserialize)]
pub struct SendFriendRequestReq {
    pub username: String,
}

#[derive(Debug, Serialize)]
pub struct PendingRequestsPayload {
    pub incoming: Vec<FriendRequestItem>,
    pub outgoing: Vec<FriendRequestItem>,
}

/// List accepted friends with live online status & current room ID.
pub async fn list_friends(
    State(state): State<AppState>,
    AuthUser(user): AuthUser,
) -> Result<Json<ApiResponse<Vec<FriendItem>>>, AppError> {
    let raw_rows: Vec<(PublicUser, String)> = {
        let conn = state
            .db
            .lock()
            .map_err(|_| AppError::internal("db mutex poisoned"))?;

        let mut stmt = conn
            .prepare(
                "SELECT u.id, u.username, u.display_name, u.created_at, f.created_at
                 FROM friendships f
                 JOIN users u ON u.id = CASE WHEN f.user_a = ?1 THEN f.user_b ELSE f.user_a END
                 WHERE f.user_a = ?1 OR f.user_b = ?1
                 ORDER BY u.display_name COLLATE NOCASE ASC",
            )
            .map_err(|e| AppError::internal(format!("list_friends prepare: {e}")))?;

        let iter = stmt
            .query_map([&user.id], |row| {
                Ok((
                    PublicUser {
                        id: row.get(0)?,
                        username: row.get(1)?,
                        display_name: row.get(2)?,
                        created_at: row.get(3)?,
                    },
                    row.get(4)?,
                ))
            })
            .map_err(|e| AppError::internal(format!("list_friends query: {e}")))?;

        let mut out = Vec::new();
        for item in iter {
            out.push(item.map_err(|e| AppError::internal(format!("list_friends row: {e}")))?);
        }
        out
    };

    let presence = state.presence.read().await;
    let mut friends: Vec<FriendItem> = raw_rows
        .into_iter()
        .map(|(u, friends_since)| {
            let entry = presence.online.get(&u.id);
            FriendItem {
                user: u,
                online: entry.is_some(),
                current_room_id: entry.and_then(|e| e.current_room_id.clone()),
                friends_since,
            }
        })
        .collect();

    // Sort online friends to the top for convenience.
    friends.sort_by(|a, b| {
        b.online
            .cmp(&a.online)
            .then_with(|| a.user.display_name.cmp(&b.user.display_name))
    });

    Ok(ok_json(friends))
}

/// List pending incoming and outgoing friend requests.
pub async fn list_requests(
    State(state): State<AppState>,
    AuthUser(user): AuthUser,
) -> Result<Json<ApiResponse<PendingRequestsPayload>>, AppError> {
    let conn = state
        .db
        .lock()
        .map_err(|_| AppError::internal("db mutex poisoned"))?;

    let incoming = query_requests(&conn, "r.to_id = ?1", &user.id)?;
    let outgoing = query_requests(&conn, "r.from_id = ?1", &user.id)?;
    Ok(ok_json(PendingRequestsPayload { incoming, outgoing }))
}

fn query_requests(
    conn: &rusqlite::Connection,
    filter_sql: &str,
    user_id: &str,
) -> Result<Vec<FriendRequestItem>, AppError> {
    let sql = format!(
        "SELECT r.id, r.status, r.created_at,
                fu.id, fu.username, fu.display_name, fu.created_at,
                tu.id, tu.username, tu.display_name, tu.created_at
         FROM friend_requests r
         JOIN users fu ON fu.id = r.from_id
         JOIN users tu ON tu.id = r.to_id
         WHERE {filter_sql} AND r.status = 'pending'
         ORDER BY r.created_at DESC"
    );
    let mut stmt = conn
        .prepare(&sql)
        .map_err(|e| AppError::internal(format!("query_requests prepare: {e}")))?;

    let iter = stmt
        .query_map([user_id], |row| {
            Ok(FriendRequestItem {
                id: row.get(0)?,
                status: row.get(1)?,
                created_at: row.get(2)?,
                from_user: PublicUser {
                    id: row.get(3)?,
                    username: row.get(4)?,
                    display_name: row.get(5)?,
                    created_at: row.get(6)?,
                },
                to_user: PublicUser {
                    id: row.get(7)?,
                    username: row.get(8)?,
                    display_name: row.get(9)?,
                    created_at: row.get(10)?,
                },
            })
        })
        .map_err(|e| AppError::internal(format!("query_requests query: {e}")))?;

    let mut out = Vec::new();
    for item in iter {
        out.push(item.map_err(|e| AppError::internal(format!("query_requests row: {e}")))?);
    }
    Ok(out)
}

/// Send a friend request by target username.
pub async fn send_request(
    State(state): State<AppState>,
    AuthUser(user): AuthUser,
    Json(req): Json<SendFriendRequestReq>,
) -> Result<(StatusCode, Json<ApiResponse<serde_json::Value>>), AppError> {
    let target_name = req.username.trim();
    if target_name.is_empty() {
        return Err(AppError::bad_request("INVALID_USERNAME", "请输入好友用户名"));
    }

    let req_id = Uuid::new_v4().to_string();
    let now = Utc::now().to_rfc3339();

    let (target_id, auto_accepted) = {
        let conn = state
            .db
            .lock()
            .map_err(|_| AppError::internal("db mutex poisoned"))?;

        let target = db::find_user_by_username(&conn, target_name)?
            .ok_or_else(|| AppError::not_found("USER_NOT_FOUND", "未找到该用户"))?;

        if target.id == user.id {
            return Err(AppError::bad_request("CANNOT_ADD_SELF", "不能添加自己为好友"));
        }

        if db::are_friends(&conn, &user.id, &target.id)? {
            return Err(AppError::conflict("ALREADY_FRIENDS", "你们已经是好友了"));
        }

        // Check if target already sent us a pending request -> auto-accept!
        let reverse_id: Option<String> = conn
            .query_row(
                "SELECT id FROM friend_requests
                 WHERE from_id = ?1 AND to_id = ?2 AND status = 'pending'",
                (&target.id, &user.id),
                |row| row.get(0),
            )
            .optional()
            .map_err(|e| AppError::internal(format!("check reverse request: {e}")))?;

        if let Some(rev_id) = reverse_id {
            let (ua, ub) = db::ordered_pair(&user.id, &target.id);
            conn.execute(
                "UPDATE friend_requests SET status = 'accepted', updated_at = ?1 WHERE id = ?2",
                (&now, &rev_id),
            )
            .map_err(|e| AppError::internal(format!("auto-accept update: {e}")))?;
            conn.execute(
                "INSERT OR IGNORE INTO friendships (user_a, user_b, created_at)
                 VALUES (?1, ?2, ?3)",
                (&ua, &ub, &now),
            )
            .map_err(|e| AppError::internal(format!("auto-accept insert: {e}")))?;
            (target.id, true)
        } else {
            let dup: Option<String> = conn
                .query_row(
                    "SELECT id FROM friend_requests
                     WHERE from_id = ?1 AND to_id = ?2 AND status = 'pending'",
                    (&user.id, &target.id),
                    |row| row.get(0),
                )
                .optional()
                .map_err(|e| AppError::internal(format!("check dup request: {e}")))?;

            if dup.is_some() {
                return Err(AppError::conflict("REQUEST_EXISTS", "已发送过好友申请，等待对方确认"));
            }

            conn.execute(
                "INSERT INTO friend_requests (id, from_id, to_id, status, created_at, updated_at)
                 VALUES (?1, ?2, ?3, 'pending', ?4, ?4)",
                (&req_id, &user.id, &target.id, &now),
            )
            .map_err(|e| AppError::internal(format!("insert friend_request: {e}")))?;
            (target.id, false)
        }
    };

    Ok((
        StatusCode::CREATED,
        ok_json(serde_json::json!({
            "id": req_id,
            "target_user_id": target_id,
            "auto_accepted": auto_accepted,
        })),
    ))
}

/// Accept an incoming pending friend request.
pub async fn accept_request(
    State(state): State<AppState>,
    AuthUser(user): AuthUser,
    Path(id): Path<String>,
) -> Result<Json<ApiResponse<serde_json::Value>>, AppError> {
    let now = Utc::now().to_rfc3339();
    let conn = state
        .db
        .lock()
        .map_err(|_| AppError::internal("db mutex poisoned"))?;

    let row: Option<(String, String, String)> = conn
        .query_row(
            "SELECT from_id, to_id, status FROM friend_requests WHERE id = ?1",
            [&id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()
        .map_err(|e| AppError::internal(format!("accept load: {e}")))?;

    let (from_id, to_id, status) =
        row.ok_or_else(|| AppError::not_found("REQUEST_NOT_FOUND", "好友申请不存在"))?;

    if to_id != user.id {
        return Err(AppError::forbidden("FORBIDDEN", "无权操作该好友申请"));
    }
    if status != "pending" {
        return Err(AppError::bad_request("REQUEST_NOT_PENDING", "该申请已处理"));
    }

    let (ua, ub) = db::ordered_pair(&from_id, &to_id);
    conn.execute(
        "UPDATE friend_requests SET status = 'accepted', updated_at = ?1 WHERE id = ?2",
        (&now, &id),
    )
    .map_err(|e| AppError::internal(format!("accept update: {e}")))?;
    conn.execute(
        "INSERT OR IGNORE INTO friendships (user_a, user_b, created_at) VALUES (?1, ?2, ?3)",
        (&ua, &ub, &now),
    )
    .map_err(|e| AppError::internal(format!("accept insert friendship: {e}")))?;

    Ok(ok_json(serde_json::json!({ "accepted": true, "friend_id": from_id })))
}

/// Reject an incoming request or cancel an outgoing pending request.
pub async fn reject_request(
    State(state): State<AppState>,
    AuthUser(user): AuthUser,
    Path(id): Path<String>,
) -> Result<Json<ApiResponse<serde_json::Value>>, AppError> {
    let now = Utc::now().to_rfc3339();
    let conn = state
        .db
        .lock()
        .map_err(|_| AppError::internal("db mutex poisoned"))?;

    let row: Option<(String, String, String)> = conn
        .query_row(
            "SELECT from_id, to_id, status FROM friend_requests WHERE id = ?1",
            [&id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()
        .map_err(|e| AppError::internal(format!("reject load: {e}")))?;

    let (from_id, to_id, status) =
        row.ok_or_else(|| AppError::not_found("REQUEST_NOT_FOUND", "好友申请不存在"))?;

    if from_id != user.id && to_id != user.id {
        return Err(AppError::forbidden("FORBIDDEN", "无权操作该好友申请"));
    }
    if status != "pending" {
        return Err(AppError::bad_request("REQUEST_NOT_PENDING", "该申请已处理"));
    }

    conn.execute(
        "UPDATE friend_requests SET status = 'rejected', updated_at = ?1 WHERE id = ?2",
        (&now, &id),
    )
    .map_err(|e| AppError::internal(format!("reject update: {e}")))?;

    Ok(ok_json(serde_json::json!({ "rejected": true, "id": id })))
}

/// Remove an existing mutual friendship.
pub async fn delete_friend(
    State(state): State<AppState>,
    AuthUser(user): AuthUser,
    Path(friend_id): Path<String>,
) -> Result<Json<ApiResponse<serde_json::Value>>, AppError> {
    let (ua, ub) = db::ordered_pair(&user.id, &friend_id);
    let conn = state
        .db
        .lock()
        .map_err(|_| AppError::internal("db mutex poisoned"))?;

    let changed = conn
        .execute(
            "DELETE FROM friendships WHERE user_a = ?1 AND user_b = ?2",
            (&ua, &ub),
        )
        .map_err(|e| AppError::internal(format!("delete_friend: {e}")))?;

    if changed == 0 {
        return Err(AppError::not_found("NOT_FRIENDS", "好友关系不存在"));
    }

    Ok(ok_json(serde_json::json!({ "deleted": true, "friend_id": friend_id })))
}
