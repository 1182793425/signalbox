use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, Mutex},
    time::Instant,
};

use signalbox_protocol::{
    BootstrapPeer, CandidateAddr, NatType, NetworkHint, PeerIdentity, RoomSummary, ServerSignalMsg,
};
use rusqlite::Connection;
use tokio::sync::{mpsc, RwLock};

use crate::config::Config;

pub type SignalTx = mpsc::UnboundedSender<ServerSignalMsg>;

#[derive(Clone)]
pub struct AppState {
    pub config: Config,
    pub db: Arc<Mutex<Connection>>,
    pub presence: Arc<RwLock<PresenceState>>,
}

#[derive(Default)]
pub struct PresenceState {
    /// Connected users: user_id -> active WebSocket sender & current room.
    pub online: HashMap<String, OnlineEntry>,
    /// Live signaling rooms (zero business data, only metadata & peer cards).
    pub rooms: HashMap<String, LiveRoom>,
    /// Anti-brute-force tracker for room password failures: `room_id -> (fail_count, window_start)`.
    pub join_failures: HashMap<String, (u32, Instant)>,
}

pub struct OnlineEntry {
    pub conn_id: String,
    pub tx: SignalTx,
    pub current_room_id: Option<String>,
}

pub struct LiveRoom {
    pub id: String,
    pub name: String,
    pub password_hash: Option<String>,
    pub hidden: bool,
    pub host_id: String,
    pub host_name: String,
    pub members: HashMap<String, RoomMember>,
    pub manual_relay_peer_id: Option<String>,
    pub active_relay_peer_id: Option<String>,
}

#[derive(Clone)]
pub struct RoomMember {
    pub user_id: String,
    pub display_name: String,
    pub public_key: String,
    pub virtual_ip: String,
    pub candidates: Vec<CandidateAddr>,
    pub network: NetworkHint,
}

impl RoomMember {
    pub fn to_bootstrap_peer(&self) -> BootstrapPeer {
        BootstrapPeer {
            identity: PeerIdentity {
                peer_id: self.user_id.clone(),
                display_name: self.display_name.clone(),
                public_key: self.public_key.clone(),
                virtual_ip: Some(self.virtual_ip.clone()),
            },
            candidates: self.candidates.clone(),
            network: self.network.clone(),
        }
    }
}

impl LiveRoom {
    /// Allocates the lowest free IP in 10.88.0.2..=10.88.0.254 so leaving members release their IP.
    pub fn allocate_ip(&self) -> Option<String> {
        let used: HashSet<&str> = self
            .members
            .values()
            .map(|m| m.virtual_ip.as_str())
            .collect();
        for octet in 2u8..=254u8 {
            let candidate = format!("10.88.0.{octet}");
            if !used.contains(candidate.as_str()) {
                return Some(candidate);
            }
        }
        None
    }

    pub fn summary(&self) -> RoomSummary {
        RoomSummary {
            id: self.id.clone(),
            name: self.name.clone(),
            has_password: self.password_hash.is_some(),
            host_id: self.host_id.clone(),
            host_name: self.host_name.clone(),
            member_count: self.members.len(),
            relay_peer_id: self.active_relay_peer_id.clone(),
        }
    }

    /// Recomputes the active relay peer:
    /// manual pin takes priority (if still in room); otherwise auto-elect by network score.
    /// Returns Some((new_relay, is_manual)) if changed.
    pub fn recompute_relay(&mut self) -> Option<(Option<String>, bool)> {
        if let Some(pin) = &self.manual_relay_peer_id {
            if self.members.contains_key(pin) {
                let changed = self.active_relay_peer_id.as_deref() != Some(pin.as_str());
                self.active_relay_peer_id = Some(pin.clone());
                return if changed {
                    Some((self.active_relay_peer_id.clone(), true))
                } else {
                    None
                };
            } else {
                self.manual_relay_peer_id = None;
            }
        }

        let best = self
            .members
            .values()
            .filter(|m| m.network.allow_relay)
            .max_by(|a, b| relay_score(&a.network).total_cmp(&relay_score(&b.network)))
            .map(|m| m.user_id.clone());

        let changed = self.active_relay_peer_id != best;
        self.active_relay_peer_id = best.clone();
        if changed {
            Some((best, false))
        } else {
            None
        }
    }
}

fn relay_score(net: &NetworkHint) -> f32 {
    let nat = match net.nat_type {
        NatType::Open => 100.0,
        NatType::FullCone => 70.0,
        NatType::Restricted => 40.0,
        NatType::Unknown => 20.0,
        NatType::Symmetric => 5.0,
    };
    let ipv6 = if net.has_ipv6 { 25.0 } else { 0.0 };
    let up = net.upload_mbps.unwrap_or(0.0).min(500.0) * 0.2;
    nat + ipv6 + up
}
