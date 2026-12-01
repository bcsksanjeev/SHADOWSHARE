use libp2p::{
    StreamProtocol, identify, mdns, ping,
    request_response::{self, ProtocolSupport},
    swarm::NetworkBehaviour,
    swarm::behaviour::toggle::Toggle,
};
use libp2p_identity::PublicKey;
use serde::{Deserialize, Serialize};

pub const APPROVAL_PROTOCOL: &str = "/shadowshare/connection-approval/1.0.0";

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ApprovalRequest {
    pub protocol_version: u8,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "camelCase")]
pub enum ApprovalResponse {
    Accepted,
    Rejected { reason: String },
    TimedOut,
}

/// Core libp2p network behaviour for SHADOWSHARE Stage 2.4.1.
/// Includes Identify, Ping, toggleable mDNS, and authenticated connection approval
/// over Noise + Yamux.
#[allow(unreachable_code)]
#[derive(NetworkBehaviour)]
pub struct ShadowBehaviour {
    pub identify: identify::Behaviour,
    pub ping: ping::Behaviour,
    pub mdns: Toggle<mdns::tokio::Behaviour>,
    pub approval: request_response::json::Behaviour<ApprovalRequest, ApprovalResponse>,
}

impl ShadowBehaviour {
    pub fn new(local_public_key: PublicKey, enable_mdns: bool) -> Result<Self, String> {
        let local_peer_id = local_public_key.to_peer_id();
        let identify_config =
            identify::Config::new("/shadowshare/0.1.0".to_string(), local_public_key);

        let mdns_behaviour = if enable_mdns {
            let behaviour = mdns::tokio::Behaviour::new(mdns::Config::default(), local_peer_id)
                .map_err(|err| format!("Failed to initialize mDNS discovery: {err}"))?;
            Toggle::from(Some(behaviour))
        } else {
            Toggle::from(None)
        };

        let approval = request_response::json::Behaviour::new(
            [(
                StreamProtocol::new(APPROVAL_PROTOCOL),
                ProtocolSupport::Full,
            )],
            request_response::Config::default(),
        );

        Ok(Self {
            identify: identify::Behaviour::new(identify_config),
            ping: ping::Behaviour::new(ping::Config::default()),
            mdns: mdns_behaviour,
            approval,
        })
    }
}
