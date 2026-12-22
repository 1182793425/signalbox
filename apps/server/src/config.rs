use std::env;

#[derive(Debug, Clone)]
pub struct Config {
    pub bind_addr: String,
    pub db_path: String,
    pub jwt_secret: String,
    pub jwt_ttl_days: i64,
}

impl Config {
    pub fn from_env() -> Self {
        let _ = dotenvy::dotenv();

        let bind_addr = env::var("BIND_ADDR").unwrap_or_else(|_| "0.0.0.0:8090".to_string());
        let db_path = env::var("DB_PATH").unwrap_or_else(|_| "./data/signalbox.db".to_string());
        let jwt_secret = env::var("JWT_SECRET").unwrap_or_else(|_| {
            tracing::warn!(
                "JWT_SECRET not set; generating ephemeral secret (sessions will reset on restart)"
            );
            uuid::Uuid::new_v4().to_string() + &uuid::Uuid::new_v4().to_string()
        });
        let jwt_ttl_days = env::var("JWT_TTL_DAYS")
            .ok()
            .and_then(|v| v.parse::<i64>().ok())
            .filter(|v| *v > 0 && *v <= 365)
            .unwrap_or(30);

        Self {
            bind_addr,
            db_path,
            jwt_secret,
            jwt_ttl_days,
        }
    }
}
