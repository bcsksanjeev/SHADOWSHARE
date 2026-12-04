use std::env;
use std::path::PathBuf;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use futures::StreamExt;
use libp2p::{
    Multiaddr, StreamProtocol, SwarmBuilder, autonat,
    core::multiaddr::Protocol,
    identify, kad, noise, ping, relay,
    request_response::{self, ProtocolSupport},
    swarm::{NetworkBehaviour, SwarmEvent},
    tcp, yamux,
};
use libp2p_identity::Keypair;
use shadowshare_lib::network::behaviour::{GLOBAL_PRESENCE_PROTOCOL, PresenceAck, PresenceWire};
use shadowshare_lib::network::internet::PresenceDirectory;

const SHADOWSHARE_KAD_PROTOCOL: &str = "/shadowshare/kad/1.0.0";
const PRESENCE_TTL_SECS: u64 = 180;
// Strict signaling-only DCUtR caps: enough ONLY for Noise handshake + `/libp2p/dcutr`
// Connect/Sync messages (~200 bytes). Physically blocks bulk file/session forwarding.
const SIGNALING_MAX_CIRCUIT_BYTES: u64 = 32 * 1024; // 32 KiB max
const SIGNALING_MAX_CIRCUIT_SECS: u64 = 20; // 20s ephemeral window

#[derive(NetworkBehaviour)]
#[allow(unreachable_code)]
struct RelayNodeBehaviour {
    identify: identify::Behaviour,
    ping: ping::Behaviour,
    relay: relay::Behaviour,
    autonat: autonat::Behaviour,
    kad: kad::Behaviour<kad::store::MemoryStore>,
    presence: request_response::json::Behaviour<PresenceWire, PresenceAck>,
}

fn current_epoch_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

fn load_or_generate_keypair(key_path: Option<&PathBuf>) -> Result<Keypair, String> {
    if let Some(path) = key_path {
        if path.exists() {
            let bytes = std::fs::read(path)
                .map_err(|e| format!("Failed reading keypair file {}: {e}", path.display()))?;
            return Keypair::from_protobuf_encoding(&bytes).map_err(|e| {
                format!(
                    "Invalid protobuf Ed25519 keypair in {}: {e}",
                    path.display()
                )
            });
        }
        let generated = Keypair::generate_ed25519();
        let encoded = generated
            .to_protobuf_encoding()
            .map_err(|e| format!("Failed encoding keypair: {e}"))?;
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)
                .map_err(|e| format!("Failed creating parent directory: {e}"))?;
        }
        std::fs::write(path, encoded)
            .map_err(|e| format!("Failed writing keypair file {}: {e}", path.display()))?;
        Ok(generated)
    } else {
        Ok(Keypair::generate_ed25519())
    }
}

fn print_usage() {
    eprintln!(
        "SHADOWSHARE Bootstrap + AutoNAT + DCUtR Signaling Helper (Direct P2P Only — No File Forwarding)\n\
         Usage:\n\
           shadowshare-relay [--listen <multiaddr>] [--external <multiaddr>] [--keypair <path>] [--allow-private-autonat]\n\
         Defaults:\n\
           --listen /ip4/0.0.0.0/tcp/4001\n\
           Signaling caps: max {SIGNALING_MAX_CIRCUIT_BYTES} bytes, max {SIGNALING_MAX_CIRCUIT_SECS}s per circuit"
    );
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut listen_addr: String = "/ip4/0.0.0.0/tcp/4001".to_string();
    let mut external_addrs: Vec<Multiaddr> = Vec::new();
    let mut key_path: Option<PathBuf> = None;
    let mut allow_private_autonat = false;

    let mut args = env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--listen" => {
                listen_addr = args.next().ok_or("Missing value for --listen")?;
            }
            "--external" => {
                let raw = args.next().ok_or("Missing value for --external")?;
                external_addrs.push(raw.parse()?);
            }
            "--keypair" => {
                key_path = Some(PathBuf::from(
                    args.next().ok_or("Missing value for --keypair")?,
                ));
            }
            "--allow-private-autonat" => {
                allow_private_autonat = true;
            }
            "-h" | "--help" => {
                print_usage();
                return Ok(());
            }
            other => {
                print_usage();
                return Err(format!("Unknown argument: {other}").into());
            }
        }
    }

    let keypair = load_or_generate_keypair(key_path.as_ref())?;
    let local_peer_id = keypair.public().to_peer_id();

    let mut relay_config = relay::Config::default();
    relay_config.max_circuit_bytes = SIGNALING_MAX_CIRCUIT_BYTES;
    relay_config.max_circuit_duration = Duration::from_secs(SIGNALING_MAX_CIRCUIT_SECS);
    relay_config.max_reservations = 256;
    relay_config.max_circuits = 64;

    let mut kad_config = kad::Config::new(StreamProtocol::new(SHADOWSHARE_KAD_PROTOCOL));
    kad_config.set_record_ttl(Some(Duration::from_secs(PRESENCE_TTL_SECS)));
    let mut kad_behaviour = kad::Behaviour::with_config(
        local_peer_id,
        kad::store::MemoryStore::new(local_peer_id),
        kad_config,
    );
    kad_behaviour.set_mode(Some(kad::Mode::Server));

    let autonat_behaviour = autonat::Behaviour::new(
        local_peer_id,
        autonat::Config {
            only_global_ips: !allow_private_autonat,
            ..Default::default()
        },
    );

    let presence = request_response::json::Behaviour::new(
        [(
            StreamProtocol::new(GLOBAL_PRESENCE_PROTOCOL),
            ProtocolSupport::Full,
        )],
        request_response::Config::default().with_request_timeout(Duration::from_secs(10)),
    );

    let behaviour = RelayNodeBehaviour {
        identify: identify::Behaviour::new(
            identify::Config::new("/shadowshare/0.1.0".to_string(), keypair.public())
                .with_push_listen_addr_updates(true),
        ),
        ping: ping::Behaviour::new(ping::Config::default()),
        relay: relay::Behaviour::new(local_peer_id, relay_config),
        autonat: autonat_behaviour,
        kad: kad_behaviour,
        presence,
    };
    let mut presence_dir = PresenceDirectory::default();

    let mut swarm = SwarmBuilder::with_existing_identity(keypair)
        .with_tokio()
        .with_tcp(
            tcp::Config::default(),
            noise::Config::new,
            yamux::Config::default,
        )?
        .with_dns()?
        .with_behaviour(|_| behaviour)?
        .with_swarm_config(|cfg| cfg.with_idle_connection_timeout(Duration::from_secs(60)))
        .build();

    let parsed_listen: Multiaddr = listen_addr.parse()?;
    swarm.listen_on(parsed_listen)?;
    for ext in &external_addrs {
        swarm.add_external_address(ext.clone());
        println!("Configured external multiaddr: {ext}/p2p/{local_peer_id}");
    }

    println!("SHADOWSHARE Relay / Bootstrap / AutoNAT Peer ID: {local_peer_id}");
    println!("Listening on {listen_addr}");

    loop {
        match swarm.select_next_some().await {
            SwarmEvent::NewListenAddr { address, .. } => {
                println!("Shareable relay/bootstrap multiaddr: {address}/p2p/{local_peer_id}");
            }
            SwarmEvent::Behaviour(RelayNodeBehaviourEvent::Identify(
                identify::Event::Received { peer_id, info, .. },
            )) => {
                if info
                    .protocols
                    .iter()
                    .any(|p| p == &StreamProtocol::new(SHADOWSHARE_KAD_PROTOCOL))
                {
                    for addr in info.listen_addrs {
                        let is_relayed = addr.iter().any(|p| matches!(p, Protocol::P2pCircuit));
                        let is_routable = match addr.iter().next() {
                            Some(Protocol::Ip4(ip)) => {
                                allow_private_autonat || (!ip.is_private() && !ip.is_loopback())
                            }
                            Some(Protocol::Ip6(ip)) => allow_private_autonat || !ip.is_loopback(),
                            _ => false,
                        };
                        if !is_relayed && is_routable {
                            swarm.behaviour_mut().kad.add_address(&peer_id, addr);
                        }
                    }
                }
            }
            SwarmEvent::Behaviour(RelayNodeBehaviourEvent::Relay(ev)) => {
                println!("[Relay] {ev:?}");
            }
            SwarmEvent::Behaviour(RelayNodeBehaviourEvent::Autonat(
                autonat::Event::InboundProbe(ev),
            )) => {
                println!("[AutoNAT Probe] {ev:?}");
            }
            SwarmEvent::Behaviour(RelayNodeBehaviourEvent::Presence(
                request_response::Event::Message { peer, message, .. },
            )) => {
                let now_ms = current_epoch_ms();
                if let request_response::Message::Request {
                    request, channel, ..
                } = message
                {
                    let ack = match request {
                        PresenceWire::Announce { envelope } => {
                            match presence_dir.ingest(&envelope, now_ms, allow_private_autonat) {
                                Ok(verified) if verified.peer_id == peer => PresenceAck::Stored,
                                Ok(_) => PresenceAck::Rejected {
                                    reason: "Sender PeerId does not match presence PeerId."
                                        .to_string(),
                                },
                                Err(err) => PresenceAck::Rejected { reason: err },
                            }
                        }
                        PresenceWire::FetchDirectory { limit } => PresenceAck::Directory {
                            entries: presence_dir.export_active(now_ms, limit.min(200)),
                        },
                    };
                    let _ = swarm.behaviour_mut().presence.send_response(channel, ack);
                }
            }
            _ => {}
        }
    }
}
