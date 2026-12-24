mod auth;
mod config;
mod db;
mod error;
mod routes;
mod state;
mod stun;

use std::{
    net::SocketAddr,
    sync::{Arc, Mutex},
};

use axum::{
    routing::{delete, get, post},
    Json, Router,
};
use tower_http::{cors::CorsLayer, trace::TraceLayer};
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt};

use crate::{config::Config, state::AppState};

async fn health() -> Json<serde_json::Value> {
    Json(serde_json::json!({
        "ok": true,
        "service": "signalbox-server",
    }))
}

#[tokio::main]
async fn main() {
    tracing_subscriber::registry()
        .with(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "signalbox_server=info,tower_http=info".into()),
        )
        .with(tracing_subscriber::fmt::layer())
        .init();

    let cfg = Config::from_env();
    let conn = db::open_and_init(&cfg.db_path).expect("failed to initialize sqlite database");
    let state = AppState {
        config: cfg.clone(),
        db: Arc::new(Mutex::new(conn)),
        presence: Default::default(),
    };

    let app = Router::new()
        .route("/health", get(health))
        // Auth (Account mode)
        .route("/api/auth/register", post(routes::auth::register))
        .route("/api/auth/login", post(routes::auth::login))
        .route("/api/auth/me", get(routes::auth::me))
        .route("/api/auth/logout", post(routes::auth::logout))
        // Friends
        .route("/api/friends", get(routes::friends::list_friends))
        .route("/api/friends/requests", get(routes::friends::list_requests))
        .route("/api/friends/request", post(routes::friends::send_request))
        .route(
            "/api/friends/requests/:id/accept",
            post(routes::friends::accept_request),
        )
        .route(
            "/api/friends/requests/:id/reject",
            post(routes::friends::reject_request),
        )
        .route("/api/friends/:friend_id", delete(routes::friends::delete_friend))
        // Rooms & signaling (zero business data relay)
        .route("/api/rooms", get(routes::rooms::list_rooms))
        .route("/ws/signal", get(routes::ws::signal_ws))
        .layer(CorsLayer::permissive())
        .layer(TraceLayer::new_for_http())
        .with_state(state);

    let addr: SocketAddr = cfg
        .bind_addr
        .parse()
        .expect("BIND_ADDR must be a valid socket address like 0.0.0.0:8090");

    let stun_addr = std::env::var("STUN_ADDR").unwrap_or_else(|_| cfg.bind_addr.clone());
    tokio::spawn(stun::run_stun_server(stun_addr));

        tracing::info!("signalbox signaling server listening on http://{addr}");
    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .expect("failed to bind address");
    axum::serve(listener, app)
        .await
        .expect("server terminated with error");
}
