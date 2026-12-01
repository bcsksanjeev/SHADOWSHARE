use std::fmt;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NetworkError {
    IdentityUnavailable(String),
    SwarmInitFailed(String),
    InvalidListenAddress(String),
    BindFailed(String),
    NodeNotRunning,
    InvalidPeerId(String),
    SelfConnectionNotAllowed,
    PeerNotDiscovered(String),
    DuplicateConnection(String),
    ApprovalRequestNotFound(String),
    UnauthorizedPeer(String),
}

impl fmt::Display for NetworkError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::IdentityUnavailable(msg) => write!(f, "{msg}"),
            Self::SwarmInitFailed(msg) => write!(f, "Failed to initialize libp2p swarm: {msg}"),
            Self::InvalidListenAddress(msg) => write!(f, "Invalid listen multiaddr: {msg}"),
            Self::BindFailed(msg) => write!(f, "Failed to bind listener: {msg}"),
            Self::NodeNotRunning => {
                write!(
                    f,
                    "Local libp2p node is not running. Start the node or Local Network Discovery first."
                )
            }
            Self::InvalidPeerId(msg) => write!(f, "Invalid Peer ID: {msg}"),
            Self::SelfConnectionNotAllowed => {
                write!(f, "Cannot connect to the local node itself.")
            }
            Self::PeerNotDiscovered(peer_id) => write!(
                f,
                "No discovered LAN, internet, or relayed address available for peer {peer_id} (peer may have expired)."
            ),
            Self::DuplicateConnection(msg) => write!(f, "{msg}"),
            Self::ApprovalRequestNotFound(id) => {
                write!(f, "Connection request '{id}' was not found or has expired.")
            }
            Self::UnauthorizedPeer(peer_id) => write!(
                f,
                "Peer {peer_id} is not approved for application-level operations."
            ),
        }
    }
}

impl std::error::Error for NetworkError {}
