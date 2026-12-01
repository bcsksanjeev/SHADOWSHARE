use libp2p::{identify, mdns, ping, swarm::NetworkBehaviour, swarm::behaviour::toggle::Toggle};
use libp2p_identity::PublicKey;

/// Core libp2p network behaviour for SHADOWSHARE Stage 2.3.
/// Preserves Identify and Ping, and adds toggleable mDNS for explicit
/// Local Network Discovery mode. DHT, relay, and file transfers remain excluded.
#[allow(unreachable_code)]
#[derive(NetworkBehaviour)]
pub struct ShadowBehaviour {
    pub identify: identify::Behaviour,
    pub ping: ping::Behaviour,
    pub mdns: Toggle<mdns::tokio::Behaviour>,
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

        Ok(Self {
            identify: identify::Behaviour::new(identify_config),
            ping: ping::Behaviour::new(ping::Config::default()),
            mdns: mdns_behaviour,
        })
    }
}
