use axum::{extract::State, Json};
use signalbox_protocol::{ApiResponse, RoomSummary};

use crate::{error::ok_json, state::AppState};

/// List active signaling rooms (lightweight metadata only).
pub async fn list_rooms(
    State(state): State<AppState>,
) -> Json<ApiResponse<Vec<RoomSummary>>> {
    let presence = state.presence.read().await;
    let rooms = presence.rooms.values().map(|r| r.summary()).collect();
    ok_json(rooms)
}
