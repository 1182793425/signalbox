use axum::{
    extract::{Query, State},
    http::HeaderMap,
    Json,
};
use serde::Deserialize;
use signalbox_protocol::{ApiResponse, RoomSummary};

use crate::{
    error::{ok_json, AppError},
    state::AppState,
};

#[derive(Debug, Deserialize)]
pub struct RoomsQuery {
    pub access_key: Option<String>,
}

/// List active public signaling rooms (hidden rooms are excluded; requires access_key if configured).
pub async fn list_rooms(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<RoomsQuery>,
) -> Result<Json<ApiResponse<Vec<RoomSummary>>>, AppError> {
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
    let presence = state.presence.read().await;
    let rooms = presence
        .rooms
        .values()
        .filter(|r| !r.hidden)
        .map(|r| r.summary())
        .collect();
    Ok(ok_json(rooms))
}
