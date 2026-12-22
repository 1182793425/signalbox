use axum::{extract::State, http::StatusCode, Json};
use chrono::Utc;
use signalbox_protocol::{ApiResponse, PublicUser};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{
    auth::{hash_password_async, sign_token, verify_password_async, AuthUser},
    db,
    error::{ok_json, AppError},
    routes::ws::kick_user_ws,
    state::AppState,
};

#[derive(Debug, Deserialize)]
pub struct RegisterReq {
    pub username: String,
    pub password: String,
    pub display_name: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct LoginReq {
    pub username: String,
    pub password: String,
}

#[derive(Debug, Serialize)]
pub struct AuthPayload {
    pub token: String,
    pub user: PublicUser,
}

fn validate_username(u: &str) -> Result<(), AppError> {
    if u.len() < 3 || u.len() > 32 {
        return Err(AppError::bad_request(
            "INVALID_USERNAME",
            "用户名长度需在 3～32 个字符之间",
        ));
    }
    if !u
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
    {
        return Err(AppError::bad_request(
            "INVALID_USERNAME",
            "用户名仅支持英文字母、数字、下划线或连字符",
        ));
    }
    Ok(())
}

pub async fn register(
    State(state): State<AppState>,
    Json(req): Json<RegisterReq>,
) -> Result<(StatusCode, Json<ApiResponse<AuthPayload>>), AppError> {
    let username = req.username.trim();
    validate_username(username)?;

    if req.password.len() < 6 || req.password.len() > 128 {
        return Err(AppError::bad_request(
            "INVALID_PASSWORD",
            "密码长度需在 6～128 位之间",
        ));
    }

    let display_name = req
        .display_name
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(username)
        .to_string();

    if display_name.chars().count() > 24 {
        return Err(AppError::bad_request("INVALID_DISPLAY_NAME", "昵称最多 24 字"));
    }

    let password_hash = hash_password_async(req.password).await?;
    let user_id = Uuid::new_v4().to_string();
    let now = Utc::now().to_rfc3339();

    let user = {
        let conn = state
            .db
            .lock()
            .map_err(|_| AppError::internal("db mutex poisoned"))?;

        if db::find_user_by_username(&conn, username)?.is_some() {
            return Err(AppError::conflict("USERNAME_EXISTS", "该用户名已被注册"));
        }

        conn.execute(
            "INSERT INTO users (id, username, display_name, password_hash, token_version, created_at)
             VALUES (?1, ?2, ?3, ?4, 0, ?5)",
            (&user_id, username, &display_name, &password_hash, &now),
        )
        .map_err(|e| AppError::internal(format!("insert user: {e}")))?;

        db::UserRow {
            id: user_id,
            username: username.to_string(),
            display_name,
            password_hash,
            token_version: 0,
            created_at: now,
        }
    };

    let token = sign_token(&user, &state.config.jwt_secret, state.config.jwt_ttl_days)?;
    Ok((
        StatusCode::CREATED,
        ok_json(AuthPayload {
            token,
            user: user.to_public(),
        }),
    ))
}

pub async fn login(
    State(state): State<AppState>,
    Json(req): Json<LoginReq>,
) -> Result<Json<ApiResponse<AuthPayload>>, AppError> {
    let username = req.username.trim();
    let mut user = {
        let conn = state
            .db
            .lock()
            .map_err(|_| AppError::internal("db mutex poisoned"))?;
        db::find_user_by_username(&conn, username)?
            .ok_or_else(|| AppError::unauthorized("INVALID_CREDENTIALS", "用户名或密码错误"))?
    };

    if !verify_password_async(req.password, user.password_hash.clone()).await {
        return Err(AppError::unauthorized(
            "INVALID_CREDENTIALS",
            "用户名或密码错误",
        ));
    }

    // Bump token_version so each account stays signed in on one desktop session at a time.
    user.token_version += 1;
    {
        let conn = state
            .db
            .lock()
            .map_err(|_| AppError::internal("db mutex poisoned"))?;
        conn.execute(
            "UPDATE users SET token_version = ?1 WHERE id = ?2",
            (user.token_version, &user.id),
        )
        .map_err(|e| AppError::internal(format!("bump token_version: {e}")))?;
    }

    // Immediately kick any live WebSocket from the previous session.
    kick_user_ws(&state, &user.id, "SESSION_REVOKED", "账号已在其他设备登录").await;

    let token = sign_token(&user, &state.config.jwt_secret, state.config.jwt_ttl_days)?;
    Ok(ok_json(AuthPayload {
        token,
        user: user.to_public(),
    }))
}

pub async fn me(AuthUser(user): AuthUser) -> Json<ApiResponse<PublicUser>> {
    ok_json(user.to_public())
}

pub async fn logout(
    State(state): State<AppState>,
    AuthUser(user): AuthUser,
) -> Result<Json<ApiResponse<serde_json::Value>>, AppError> {
    {
        let conn = state
            .db
            .lock()
            .map_err(|_| AppError::internal("db mutex poisoned"))?;
        conn.execute(
            "UPDATE users SET token_version = token_version + 1 WHERE id = ?1",
            [&user.id],
        )
        .map_err(|e| AppError::internal(format!("logout bump: {e}")))?;
    }
    kick_user_ws(&state, &user.id, "LOGGED_OUT", "已退出登录").await;
    Ok(ok_json(serde_json::json!({ "logged_out": true })))
}
