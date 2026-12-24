use serde::{Deserialize, Serialize};
use thiserror::Error;

/// Unified identity for a peer inside a session.
/// Identical whether the peer joined via Guest mode or Cloud Login mode.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct PeerIdentity {
    pub peer_id: String,
    pub display_name: String,
    /// Ephemeral Noise / WireGuard public key (base64).
    pub public_key: String,
    /// Virtual LAN IP assigned inside the room (e.g. "10.88.0.2").
    pub virtual_ip: Option<String>,
}

/// Candidate network address advertised by a peer during NAT traversal.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct CandidateAddr {
    /// e.g. "192.168.1.5:51820", "[240e:...]:51820", "1.2.3.4:41234"
    pub addr: String,
    pub kind: CandidateKind,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum CandidateKind {
    Lan,
    Ipv6,
    Srflx,
}

/// NAT classification used for smart relay election.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum NatType {
    Unknown,
    Open,
    FullCone,
    Restricted,
    Symmetric,
}

impl Default for NatType {
    fn default() -> Self {
        Self::Unknown
    }
}

/// Network quality hint reported by a peer for automatic relay election.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct NetworkHint {
    pub nat_type: NatType,
    pub has_ipv6: bool,
    /// Estimated upload bandwidth in Mbps (optional, user-configured or measured).
    pub upload_mbps: Option<f32>,
    /// Whether this peer consents to act as a ciphertext relay inside the room.
    pub allow_relay: bool,
}

/// Output produced by any bootstrap layer (Guest QR/link OR Cloud signaling server).
/// Once created, `core`, `swarm`, and `media` operate identically on this struct.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BootstrapPeer {
    pub identity: PeerIdentity,
    pub candidates: Vec<CandidateAddr>,
    pub network: NetworkHint,
}

#[derive(Debug, Error)]
pub enum BootstrapError {
    #[error("connection failed: {0}")]
    Connection(String),
    #[error("authentication failed: {0}")]
    Auth(String),
    #[error("invalid invitation or handshake payload: {0}")]
    InvalidPayload(String),
}

/// Unified API envelope used by `signalbox-server`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ApiErrorBody {
    pub code: String,
    pub message: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ApiResponse<T> {
    pub ok: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub data: Option<T>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<ApiErrorBody>,
}

/// Public user profile (never exposes password hash or secrets).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PublicUser {
    pub id: String,
    pub username: String,
    pub display_name: String,
    pub created_at: String,
}

/// Friend list item with live online status.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FriendItem {
    pub user: PublicUser,
    pub online: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub current_room_id: Option<String>,
    pub friends_since: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FriendRequestItem {
    pub id: String,
    pub from_user: PublicUser,
    pub to_user: PublicUser,
    pub status: String,
    pub created_at: String,
}

/// Lightweight room info exposed by the signaling server.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RoomSummary {
    pub id: String,
    pub name: String,
    pub has_password: bool,
    pub host_id: String,
    pub host_name: String,
    pub member_count: usize,
    pub relay_peer_id: Option<String>,
}

/// Messages sent from Desktop Client -> `signalbox-server` over `/ws/signal`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ClientSignalMsg {
    Ping,
    CreateRoom {
        name: String,
        #[serde(default)]
        password: Option<String>,
        #[serde(default)]
        hidden: bool,
        public_key: String,
        #[serde(default)]
        network: NetworkHint,
    },
    JoinRoom {
        room_id: String,
        #[serde(default)]
        password: Option<String>,
        public_key: String,
        #[serde(default)]
        network: NetworkHint,
    },
    LeaveRoom,
    UpdateCandidates {
        candidates: Vec<CandidateAddr>,
        #[serde(default)]
        network: NetworkHint,
    },
    /// Ask server to forward a hole-punch / SDP-like control signal to a specific peer.
    RelaySignal {
        to_peer_id: String,
        payload: serde_json::Value,
    },
    /// Host manually pins a room member as the ciphertext relay, or clears pin with None.
    SetManualRelay {
        peer_id: Option<String>,
    },
    /// Invite an online accepted friend into the sender's current room.
    InviteFriend {
        friend_id: String,
    },
    /// Host kicks a member out of the current room.
    KickMember {
        peer_id: String,
    },
    /// Host updates or clears the current room password.
    SetRoomPassword {
        password: Option<String>,
    },
}

/// Messages pushed from `signalbox-server` -> Desktop Client over `/ws/signal`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ServerSignalMsg {
    Pong,
    Welcome {
        user: PublicUser,
    },
    Error {
        code: String,
        message: String,
    },
    /// Pushed to accepted friends whenever a friend logs on/off or enters/leaves a room.
    FriendPresence {
        user_id: String,
        online: bool,
        #[serde(skip_serializing_if = "Option::is_none")]
        current_room_id: Option<String>,
    },
    RoomJoined {
        room: RoomSummary,
        self_peer: BootstrapPeer,
        peers: Vec<BootstrapPeer>,
    },
    PeerJoined {
        peer: BootstrapPeer,
    },
    PeerLeft {
        peer_id: String,
    },
    PeerCandidatesUpdated {
        peer_id: String,
        candidates: Vec<CandidateAddr>,
        network: NetworkHint,
    },
    SignalForwarded {
        from_peer_id: String,
        payload: serde_json::Value,
    },
    RelayChanged {
        relay_peer_id: Option<String>,
        manual: bool,
    },
    RoomInvite {
        room: RoomSummary,
        from_user: PublicUser,
    },
    Kicked {
        room_id: String,
        reason: String,
    },
    RoomLeft,
    RoomPasswordUpdated {
        has_password: bool,
    },
}
