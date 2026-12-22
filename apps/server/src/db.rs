use std::path::Path;

use signalbox_protocol::PublicUser;
use rusqlite::{Connection, OptionalExtension};

use crate::error::AppError;

#[derive(Debug, Clone)]
pub struct UserRow {
    pub id: String,
    pub username: String,
    pub display_name: String,
    pub password_hash: String,
    pub token_version: i64,
    pub created_at: String,
}

impl UserRow {
    pub fn to_public(&self) -> PublicUser {
        PublicUser {
            id: self.id.clone(),
            username: self.username.clone(),
            display_name: self.display_name.clone(),
            created_at: self.created_at.clone(),
        }
    }
}

pub fn open_and_init(db_path: &str) -> Result<Connection, rusqlite::Error> {
    if let Some(parent) = Path::new(db_path).parent() {
        if !parent.as_os_str().is_empty() {
            let _ = std::fs::create_dir_all(parent);
        }
    }

    let conn = Connection::open(db_path)?;
    conn.execute_batch(
        r#"
        PRAGMA journal_mode = WAL;
        PRAGMA foreign_keys = ON;

        CREATE TABLE IF NOT EXISTS users (
            id            TEXT PRIMARY KEY,
            username      TEXT NOT NULL UNIQUE COLLATE NOCASE,
            display_name  TEXT NOT NULL,
            password_hash TEXT NOT NULL,
            token_version INTEGER NOT NULL DEFAULT 0,
            created_at    TEXT NOT NULL
        );

        -- Mutual friendships stored as two ordered rows (user_id < friend_id)
        CREATE TABLE IF NOT EXISTS friendships (
            user_a     TEXT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
            user_b     TEXT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
            created_at TEXT NOT NULL,
            PRIMARY KEY (user_a, user_b),
            CHECK (user_a < user_b)
        );

        CREATE INDEX IF NOT EXISTS idx_friendships_b ON friendships(user_b);

        CREATE TABLE IF NOT EXISTS friend_requests (
            id         TEXT PRIMARY KEY,
            from_id    TEXT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
            to_id      TEXT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
            status     TEXT NOT NULL CHECK (status IN ('pending', 'accepted', 'rejected')),
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL
        );

        CREATE INDEX IF NOT EXISTS idx_fr_to_status ON friend_requests(to_id, status);
        CREATE INDEX IF NOT EXISTS idx_fr_from_status ON friend_requests(from_id, status);
        "#,
    )?;
    Ok(conn)
}

pub fn ordered_pair(a: &str, b: &str) -> (String, String) {
    if a < b {
        (a.to_string(), b.to_string())
    } else {
        (b.to_string(), a.to_string())
    }
}

pub fn find_user_by_id(conn: &Connection, id: &str) -> Result<Option<UserRow>, AppError> {
    conn.query_row(
        "SELECT id, username, display_name, password_hash, token_version, created_at
         FROM users WHERE id = ?1",
        [id],
        |row| {
            Ok(UserRow {
                id: row.get(0)?,
                username: row.get(1)?,
                display_name: row.get(2)?,
                password_hash: row.get(3)?,
                token_version: row.get(4)?,
                created_at: row.get(5)?,
            })
        },
    )
    .optional()
    .map_err(|e| AppError::internal(format!("find_user_by_id: {e}")))
}

pub fn find_user_by_username(conn: &Connection, username: &str) -> Result<Option<UserRow>, AppError> {
    conn.query_row(
        "SELECT id, username, display_name, password_hash, token_version, created_at
         FROM users WHERE username = ?1 COLLATE NOCASE",
        [username],
        |row| {
            Ok(UserRow {
                id: row.get(0)?,
                username: row.get(1)?,
                display_name: row.get(2)?,
                password_hash: row.get(3)?,
                token_version: row.get(4)?,
                created_at: row.get(5)?,
            })
        },
    )
    .optional()
    .map_err(|e| AppError::internal(format!("find_user_by_username: {e}")))
}

pub fn are_friends(conn: &Connection, a: &str, b: &str) -> Result<bool, AppError> {
    let (ua, ub) = ordered_pair(a, b);
    let exists: Option<i64> = conn
        .query_row(
            "SELECT 1 FROM friendships WHERE user_a = ?1 AND user_b = ?2",
            (&ua, &ub),
            |row| row.get(0),
        )
        .optional()
        .map_err(|e| AppError::internal(format!("are_friends: {e}")))?;
    Ok(exists.is_some())
}

pub fn list_friend_ids(conn: &Connection, user_id: &str) -> Result<Vec<String>, AppError> {
    let mut stmt = conn
        .prepare(
            "SELECT CASE WHEN user_a = ?1 THEN user_b ELSE user_a END AS fid
             FROM friendships WHERE user_a = ?1 OR user_b = ?1",
        )
        .map_err(|e| AppError::internal(format!("list_friend_ids prepare: {e}")))?;

    let rows = stmt
        .query_map([user_id], |row| row.get::<_, String>(0))
        .map_err(|e| AppError::internal(format!("list_friend_ids query: {e}")))?;

    let mut out = Vec::new();
    for r in rows {
        out.push(r.map_err(|e| AppError::internal(format!("list_friend_ids row: {e}")))?);
    }
    Ok(out)
}
