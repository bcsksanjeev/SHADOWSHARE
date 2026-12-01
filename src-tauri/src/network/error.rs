use std::fmt;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NetworkError {
    IdentityUnavailable(String),
    SwarmInitFailed(String),
    InvalidListenAddress(String),
    BindFailed(String),
}

impl fmt::Display for NetworkError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::IdentityUnavailable(msg) => write!(f, "{msg}"),
            Self::SwarmInitFailed(msg) => write!(f, "Failed to initialize libp2p swarm: {msg}"),
            Self::InvalidListenAddress(msg) => write!(f, "Invalid listen multiaddr: {msg}"),
            Self::BindFailed(msg) => write!(f, "Failed to bind loopback listener: {msg}"),
        }
    }
}

impl std::error::Error for NetworkError {}
