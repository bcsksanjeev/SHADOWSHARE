use std::{
    collections::{HashMap, HashSet, VecDeque},
    convert::Infallible,
    net::{IpAddr, Ipv4Addr, SocketAddr},
    str::FromStr,
    sync::{Arc, RwLock},
    task::{Context, Poll},
    time::{Duration, Instant},
};

use hickory_proto::{
    op::{Message, MessageType, Query},
    rr::{
        DNSClass, Name, RData, Record, RecordType,
        rdata::{PTR, TXT},
    },
};
use libp2p::{
    Multiaddr, PeerId,
    core::{Endpoint, multiaddr::Protocol, transport::PortUse},
    swarm::{
        ConnectionDenied, ConnectionId, FromSwarm, ListenAddresses, NetworkBehaviour, THandler,
        THandlerInEvent, THandlerOutEvent, ToSwarm, dummy,
    },
};
use socket2::{Domain, Protocol as SockProtocol, Socket, Type};
use tokio::{
    net::UdpSocket,
    sync::{Notify, mpsc, watch},
    task::JoinHandle,
};

pub const MDNS_RECORD_TTL: Duration = Duration::from_secs(15);
pub const MDNS_QUERY_INTERVAL: Duration = Duration::from_secs(8);

const MDNS_PORT: u16 = 5353;
const IPV4_MDNS_MULTICAST: Ipv4Addr = Ipv4Addr::new(224, 0, 0, 251);
const SERVICE_NAME_FQDN: &str = "_p2p._udp.local.";
const META_QUERY_SERVICE_FQDN: &str = "_services._dns-sd._udp.local.";
const TXT_PREFIX_DNSADDR: &str = "dnsaddr=";
const TXT_PREFIX_SSGEN: &str = "ssgen=";
const TXT_PREFIX_SSBYE: &str = "ssbye=";
const TXT_PREFIX_SSPEER: &str = "sspeer=";
const GOODBYE_BURST_DELAY: Duration = Duration::from_millis(25);
const EXPIRY_GRACE: Duration = Duration::from_secs(3);

#[derive(Debug, Clone)]
pub enum ShadowMdnsEvent {
    Discovered {
        peers: Vec<(PeerId, Multiaddr)>,
        remote_generation: Option<u64>,
    },
    Refreshed {
        peers: Vec<(PeerId, Multiaddr)>,
        remote_generation: Option<u64>,
    },
    Withdrawn {
        peer_id: PeerId,
        remote_generation: Option<u64>,
        reason: String,
    },
    Expired(Vec<(PeerId, Multiaddr)>),
}

#[derive(Debug, Clone)]
pub(crate) enum ParsedMdnsPacket {
    Query {
        is_meta: bool,
        query_id: u16,
    },
    Announced {
        peer_id: PeerId,
        addrs: Vec<Multiaddr>,
        ttl_secs: u32,
        remote_generation: Option<u64>,
    },
    Withdrawn {
        peer_id: PeerId,
        remote_generation: Option<u64>,
        reason: String,
    },
}

enum WorkerEvent {
    ReceivedAnnounced {
        peer_id: PeerId,
        addrs: Vec<Multiaddr>,
        ttl: Duration,
        remote_generation: Option<u64>,
    },
    ReceivedWithdrawn {
        peer_id: PeerId,
        remote_generation: Option<u64>,
        reason: String,
    },
}

/// Abort-safe, generation-aware libp2p-compatible mDNS `NetworkBehaviour`.
///
/// Addresses three upstream `libp2p-mdns` limitations on Windows and Linux:
/// 1. Uses a single `0.0.0.0:5353` multicast socket with explicit cancellation + join handle shutdown
///    so no orphaned `SO_REUSEPORT` responders survive `Stop Discovery`.
/// 2. Broadcasts unsolicited announcements and RFC 6762 `TTL = 0` Goodbye packets (`ssbye=<gen>`)
///    so unconnected peers remove stopped nodes immediately.
/// 3. Emits address refresh events (`Refreshed`) so active peers do not prematurely expire, while
///    suppressing stale buffered announcements from previously withdrawn generations.
pub struct ShadowMdnsBehaviour {
    local_peer_id: PeerId,
    ttl: Duration,
    query_interval: Duration,
    listen_addresses: Arc<RwLock<ListenAddresses>>,
    announce_notify: Arc<Notify>,
    active_generation: Option<u64>,
    shutdown_tx: Option<watch::Sender<bool>>,
    worker_handle: Option<JoinHandle<()>>,
    event_rx: Option<mpsc::Receiver<WorkerEvent>>,
    known_addrs: HashMap<(PeerId, Multiaddr), Instant>,
    /// Tracks recently withdrawn peer generations locally so buffered multicast frames cannot
    /// emit `NewExternalAddrOfPeer` / `Discovered` after goodbye.
    suppressed_peers: HashMap<PeerId, (Option<u64>, Instant)>,
    pending_events: VecDeque<ToSwarm<ShadowMdnsEvent, Infallible>>,
    last_expiry_check: Instant,
}

impl ShadowMdnsBehaviour {
    pub fn new(
        local_peer_id: PeerId,
        enabled: bool,
        initial_generation: u64,
        ttl: Duration,
        query_interval: Duration,
    ) -> Result<Self, String> {
        let mut behaviour = Self {
            local_peer_id,
            ttl,
            query_interval,
            listen_addresses: Arc::new(RwLock::new(ListenAddresses::default())),
            announce_notify: Arc::new(Notify::new()),
            active_generation: None,
            shutdown_tx: None,
            worker_handle: None,
            event_rx: None,
            known_addrs: HashMap::new(),
            suppressed_peers: HashMap::new(),
            pending_events: VecDeque::new(),
            last_expiry_check: Instant::now(),
        };
        if enabled {
            behaviour.enable(initial_generation)?;
        }
        Ok(behaviour)
    }

    /// Starts (or restarts) mDNS discovery at the given monotonic generation.
    pub fn enable(&mut self, generation: u64) -> Result<(), String> {
        self.teardown_worker_sync();

        let cutoff = Instant::now();
        self.known_addrs.clear();
        self.suppressed_peers.retain(|_, (_, withdrawn_at)| {
            cutoff.saturating_duration_since(*withdrawn_at) < Duration::from_secs(60)
        });
        self.pending_events.clear();

        let (tx, rx) = mpsc::channel(128);
        let (shutdown_tx, shutdown_rx) = watch::channel(false);

        let local_peer_id = self.local_peer_id;
        let ttl = self.ttl;
        let query_interval = self.query_interval;
        let listen_addresses = Arc::clone(&self.listen_addresses);
        let announce_notify = Arc::clone(&self.announce_notify);

        // Bind multicast listener synchronously so bind/permission errors surface immediately.
        let (recv_socket, send_sockets) = open_mdns_sockets()?;

        let handle = tokio::spawn(async move {
            run_mdns_worker(
                local_peer_id,
                generation,
                ttl,
                query_interval,
                listen_addresses,
                announce_notify,
                recv_socket,
                send_sockets,
                tx,
                shutdown_rx,
            )
            .await;
        });

        self.active_generation = Some(generation);
        self.shutdown_tx = Some(shutdown_tx);
        self.worker_handle = Some(handle);
        self.event_rx = Some(rx);
        self.announce_notify.notify_one();
        Ok(())
    }

    /// Stops mDNS discovery cleanly, closes UDP 5353 sockets immediately, and sends RFC 6762
    /// `TTL = 0` Goodbye multicast packets on active LAN interfaces.
    pub async fn disable_and_goodbye(&mut self) {
        let withdrawn_gen = self.active_generation.take();
        self.event_rx = None;
        let cutoff = Instant::now();
        self.known_addrs.clear();
        self.suppressed_peers.retain(|_, (_, withdrawn_at)| {
            cutoff.saturating_duration_since(*withdrawn_at) < Duration::from_secs(60)
        });
        self.pending_events.clear();

        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(true);
        }
        if let Some(handle) = self.worker_handle.take() {
            let abort_handle = handle.abort_handle();
            if tokio::time::timeout(Duration::from_millis(80), handle)
                .await
                .is_err()
            {
                abort_handle.abort();
            }
        }

        if let Some(disc_gen) = withdrawn_gen {
            let snapshot_addrs: Vec<Multiaddr> = self
                .listen_addresses
                .read()
                .map(|la| la.iter().cloned().collect())
                .unwrap_or_default();
            send_goodbye_burst(self.local_peer_id, disc_gen, &snapshot_addrs).await;
        }
    }

    /// Synchronously stops background tasks (used during Drop).
    fn teardown_worker_sync(&mut self) {
        self.active_generation = None;
        self.event_rx = None;
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(true);
        }
        if let Some(handle) = self.worker_handle.take() {
            handle.abort();
        }
    }

    /// Marks a remote peer withdrawn inside mDNS cache (called when `PeerControlMessage::DiscoveryWithdrawn` arrives).
    pub fn mark_peer_withdrawn(&mut self, peer_id: PeerId, generation: Option<u64>) {
        self.known_addrs.retain(|(p, _), _| *p != peer_id);
        let entry = self
            .suppressed_peers
            .entry(peer_id)
            .or_insert((None, Instant::now()));
        if let Some(g) = generation {
            entry.0 = Some(entry.0.map_or(g, |cur| cur.max(g)));
        }
        entry.1 = Instant::now();
    }

    fn is_suppressed(&mut self, peer_id: &PeerId, remote_gen: Option<u64>, now: Instant) -> bool {
        let Some((withdrawn_gen, withdrawn_at)) = self.suppressed_peers.get(peer_id).copied()
        else {
            return false;
        };

        if let Some(g) = remote_gen {
            if let Some(wg) = withdrawn_gen {
                if g <= wg {
                    return true;
                }
                // Strictly newer discovery generation supersedes prior withdrawal.
                self.suppressed_peers.remove(peer_id);
                return false;
            }
        }

        if now.saturating_duration_since(withdrawn_at) < Duration::from_secs(5) {
            return true;
        }
        false
    }
}

impl Drop for ShadowMdnsBehaviour {
    fn drop(&mut self) {
        self.teardown_worker_sync();
    }
}

impl NetworkBehaviour for ShadowMdnsBehaviour {
    type ConnectionHandler = dummy::ConnectionHandler;
    type ToSwarm = ShadowMdnsEvent;

    fn handle_established_inbound_connection(
        &mut self,
        _: ConnectionId,
        _: PeerId,
        _: &Multiaddr,
        _: &Multiaddr,
    ) -> Result<THandler<Self>, ConnectionDenied> {
        Ok(dummy::ConnectionHandler)
    }

    fn handle_pending_outbound_connection(
        &mut self,
        _connection_id: ConnectionId,
        maybe_peer: Option<PeerId>,
        _addresses: &[Multiaddr],
        _effective_role: Endpoint,
    ) -> Result<Vec<Multiaddr>, ConnectionDenied> {
        let Some(peer_id) = maybe_peer else {
            return Ok(vec![]);
        };
        Ok(self
            .known_addrs
            .keys()
            .filter(|(p, _)| *p == peer_id)
            .map(|(_, addr)| addr.clone())
            .collect())
    }

    fn handle_established_outbound_connection(
        &mut self,
        _: ConnectionId,
        _: PeerId,
        _: &Multiaddr,
        _: Endpoint,
        _: PortUse,
    ) -> Result<THandler<Self>, ConnectionDenied> {
        Ok(dummy::ConnectionHandler)
    }

    fn on_connection_handler_event(
        &mut self,
        _: PeerId,
        _: ConnectionId,
        ev: THandlerOutEvent<Self>,
    ) {
        match ev {}
    }

    fn on_swarm_event(&mut self, event: FromSwarm) {
        let should_announce = matches!(
            event,
            FromSwarm::NewListenAddr(_) | FromSwarm::ExpiredListenAddr(_)
        );
        if let Ok(mut guard) = self.listen_addresses.write() {
            guard.on_swarm_event(&event);
        }
        if should_announce && self.active_generation.is_some() {
            self.announce_notify.notify_one();
        }
    }

    fn poll(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<ToSwarm<Self::ToSwarm, THandlerInEvent<Self>>> {
        if let Some(ev) = self.pending_events.pop_front() {
            return Poll::Ready(ev);
        }

        if self.active_generation.is_none() {
            return Poll::Pending;
        }

        let now = Instant::now();

        let mut received_events = Vec::new();
        if let Some(rx) = &mut self.event_rx {
            while let Poll::Ready(maybe_ev) = rx.poll_recv(cx) {
                match maybe_ev {
                    Some(ev) => received_events.push(ev),
                    None => break,
                }
            }
        }

        for ev in received_events {
            match ev {
                WorkerEvent::ReceivedWithdrawn {
                    peer_id,
                    remote_generation,
                    reason,
                } => {
                    self.mark_peer_withdrawn(peer_id, remote_generation);
                    self.pending_events.push_back(ToSwarm::GenerateEvent(
                        ShadowMdnsEvent::Withdrawn {
                            peer_id,
                            remote_generation,
                            reason,
                        },
                    ));
                }
                WorkerEvent::ReceivedAnnounced {
                    peer_id,
                    addrs,
                    ttl,
                    remote_generation,
                } => {
                    if self.is_suppressed(&peer_id, remote_generation, now) {
                        continue;
                    }
                    let deadline = now + ttl.min(self.ttl) + EXPIRY_GRACE;
                    let mut newly_discovered = Vec::new();
                    let mut refreshed = Vec::new();
                    for addr in addrs {
                        let key = (peer_id, addr.clone());
                        if let Some(existing_deadline) = self.known_addrs.get_mut(&key) {
                            *existing_deadline = deadline;
                            refreshed.push((peer_id, addr));
                        } else {
                            self.known_addrs.insert(key, deadline);
                            newly_discovered.push((peer_id, addr.clone()));
                            self.pending_events
                                .push_back(ToSwarm::NewExternalAddrOfPeer {
                                    peer_id,
                                    address: addr,
                                });
                        }
                    }
                    if !newly_discovered.is_empty() {
                        self.pending_events.push_front(ToSwarm::GenerateEvent(
                            ShadowMdnsEvent::Discovered {
                                peers: newly_discovered,
                                remote_generation,
                            },
                        ));
                    }
                    if !refreshed.is_empty() {
                        self.pending_events.push_back(ToSwarm::GenerateEvent(
                            ShadowMdnsEvent::Refreshed {
                                peers: refreshed,
                                remote_generation,
                            },
                        ));
                    }
                }
            }
        }

        if now.saturating_duration_since(self.last_expiry_check) >= Duration::from_secs(1) {
            self.last_expiry_check = now;
            let expired: Vec<(PeerId, Multiaddr)> = self
                .known_addrs
                .iter()
                .filter(|(_, exp)| now >= **exp)
                .map(|((p, a), _)| (*p, a.clone()))
                .collect();
            if !expired.is_empty() {
                for key in &expired {
                    self.known_addrs.remove(key);
                }
                self.pending_events
                    .push_back(ToSwarm::GenerateEvent(ShadowMdnsEvent::Expired(expired)));
            }
        }

        if let Some(ev) = self.pending_events.pop_front() {
            return Poll::Ready(ev);
        }

        Poll::Pending
    }
}

fn active_non_loopback_ipv4_ifaces() -> Vec<Ipv4Addr> {
    let Ok(ifaces) = if_addrs::get_if_addrs() else {
        return Vec::new();
    };
    let mut ips = Vec::new();
    let mut seen = HashSet::new();
    for iface in ifaces {
        if iface.is_loopback() {
            continue;
        }
        if let if_addrs::IfAddr::V4(v4) = iface.addr {
            let ip = v4.ip;
            if ip.is_loopback() || ip.is_unspecified() || ip.is_link_local() {
                continue;
            }
            if seen.insert(ip) {
                ips.push(ip);
            }
        }
    }
    ips
}

fn create_send_socket(iface_ip: Ipv4Addr) -> Result<UdpSocket, String> {
    let sock = Socket::new(Domain::IPV4, Type::DGRAM, Some(SockProtocol::UDP))
        .map_err(|e| format!("Failed creating UDP socket for {iface_ip}: {e}"))?;
    sock.set_nonblocking(true)
        .map_err(|e| format!("Failed configuring nonblocking send socket: {e}"))?;
    sock.bind(&SocketAddr::new(IpAddr::V4(iface_ip), 0).into())
        .map_err(|e| format!("Failed binding mDNS send socket on {iface_ip}: {e}"))?;
    sock.set_multicast_if_v4(&iface_ip)
        .map_err(|e| format!("Failed setting multicast interface {iface_ip}: {e}"))?;
    sock.set_multicast_loop_v4(true)
        .map_err(|e| format!("Failed enabling multicast loop on {iface_ip}: {e}"))?;
    sock.set_multicast_ttl_v4(255)
        .map_err(|e| format!("Failed setting multicast TTL on {iface_ip}: {e}"))?;

    let std_udp: std::net::UdpSocket = sock.into();
    UdpSocket::from_std(std_udp).map_err(|e| format!("Tokio UdpSocket init error: {e}"))
}

fn open_mdns_sockets() -> Result<(UdpSocket, Vec<(Ipv4Addr, UdpSocket)>), String> {
    let recv_sock = Socket::new(Domain::IPV4, Type::DGRAM, Some(SockProtocol::UDP))
        .map_err(|e| format!("Failed creating mDNS receive socket: {e}"))?;
    recv_sock
        .set_reuse_address(true)
        .map_err(|e| format!("Failed setting SO_REUSEADDR on mDNS socket: {e}"))?;
    #[cfg(unix)]
    recv_sock
        .set_reuse_port(true)
        .map_err(|e| format!("Failed setting SO_REUSEPORT on mDNS socket: {e}"))?;
    recv_sock
        .set_nonblocking(true)
        .map_err(|e| format!("Failed setting nonblocking mDNS receive socket: {e}"))?;
    recv_sock
        .bind(&SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), MDNS_PORT).into())
        .map_err(|e| format!("Failed binding mDNS listener on UDP 5353: {e}"))?;
    recv_sock
        .set_multicast_loop_v4(true)
        .map_err(|e| format!("Failed setting mDNS multicast loop: {e}"))?;
    recv_sock
        .set_multicast_ttl_v4(255)
        .map_err(|e| format!("Failed setting mDNS multicast TTL: {e}"))?;

    let ifaces = active_non_loopback_ipv4_ifaces();
    let mut send_sockets = Vec::new();
    for ip in ifaces {
        if recv_sock
            .join_multicast_v4(&IPV4_MDNS_MULTICAST, &ip)
            .is_ok()
        {
            if let Ok(sender) = create_send_socket(ip) {
                send_sockets.push((ip, sender));
            }
        }
    }

    // Fallback join on default interface when no specific non-loopback interface succeeded (e.g. isolated VM)
    if send_sockets.is_empty() {
        let _ = recv_sock.join_multicast_v4(&IPV4_MDNS_MULTICAST, &Ipv4Addr::UNSPECIFIED);
    }

    let std_recv: std::net::UdpSocket = recv_sock.into();
    let recv_udp =
        UdpSocket::from_std(std_recv).map_err(|e| format!("Tokio recv UdpSocket error: {e}"))?;

    Ok((recv_udp, send_sockets))
}

#[allow(clippy::too_many_arguments)]
async fn run_mdns_worker(
    local_peer_id: PeerId,
    generation: u64,
    ttl: Duration,
    query_interval: Duration,
    listen_addresses: Arc<RwLock<ListenAddresses>>,
    announce_notify: Arc<Notify>,
    recv_socket: UdpSocket,
    mut send_sockets: Vec<(Ipv4Addr, UdpSocket)>,
    event_tx: mpsc::Sender<WorkerEvent>,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    let multicast_dest = SocketAddr::new(IpAddr::V4(IPV4_MDNS_MULTICAST), MDNS_PORT);
    let query_bytes = build_query_packet();
    let mut recv_buf = [0u8; 4096];

    // Send rapid initial probe queries + unsolicited announcements so both discovery directions stabilize fast.
    let mut probe_timer = tokio::time::interval(Duration::from_millis(350));
    let mut probe_count: u8 = 0;
    let mut periodic_timer = tokio::time::interval(query_interval);
    let mut iface_refresh_timer = tokio::time::interval(Duration::from_secs(3));

    loop {
        tokio::select! {
            biased;
            res = shutdown_rx.changed() => {
                if res.is_err() || *shutdown_rx.borrow() {
                    break;
                }
            }
            _ = announce_notify.notified() => {
                let addrs = read_listen_addrs(&listen_addresses);
                broadcast_announcements(&send_sockets, multicast_dest, 0, local_peer_id, &addrs, ttl, generation).await;
            }
            _ = probe_timer.tick(), if probe_count < 3 => {
                probe_count += 1;
                for (_, sock) in &send_sockets {
                    let _ = sock.send_to(&query_bytes, multicast_dest).await;
                }
                let addrs = read_listen_addrs(&listen_addresses);
                broadcast_announcements(&send_sockets, multicast_dest, 0, local_peer_id, &addrs, ttl, generation).await;
            }
            _ = periodic_timer.tick() => {
                for (_, sock) in &send_sockets {
                    let _ = sock.send_to(&query_bytes, multicast_dest).await;
                }
                let addrs = read_listen_addrs(&listen_addresses);
                broadcast_announcements(&send_sockets, multicast_dest, 0, local_peer_id, &addrs, ttl, generation).await;
            }
            _ = iface_refresh_timer.tick() => {
                let latest = active_non_loopback_ipv4_ifaces();
                let current_set: HashSet<Ipv4Addr> = send_sockets.iter().map(|(ip, _)| *ip).collect();
                for ip in latest {
                    if !current_set.contains(&ip) {
                        if let Ok(sock) = create_send_socket(ip) {
                            send_sockets.push((ip, sock));
                        }
                    }
                }
            }
            recv_res = recv_socket.recv_from(&mut recv_buf) => {
                let Ok((len, from)) = recv_res else {
                    break;
                };
                if let Some(parsed) = parse_mdns_datagram(&recv_buf[..len], from, local_peer_id) {
                    match parsed {
                        ParsedMdnsPacket::Query { is_meta, query_id } => {
                            if is_meta {
                                let meta_pkt = build_meta_discovery_packet(query_id, ttl);
                                for (_, sock) in &send_sockets {
                                    let _ = sock.send_to(&meta_pkt, multicast_dest).await;
                                }
                            } else {
                                let addrs = read_listen_addrs(&listen_addresses);
                                broadcast_announcements(&send_sockets, multicast_dest, query_id, local_peer_id, &addrs, ttl, generation).await;
                            }
                        }
                        ParsedMdnsPacket::Announced { peer_id, addrs, ttl_secs, remote_generation } => {
                            let effective_ttl = Duration::from_secs(u64::from(ttl_secs).max(1));
                            let _ = event_tx.try_send(WorkerEvent::ReceivedAnnounced {
                                peer_id,
                                addrs,
                                ttl: effective_ttl,
                                remote_generation,
                            });
                        }
                        ParsedMdnsPacket::Withdrawn { peer_id, remote_generation, reason } => {
                            let _ = event_tx.try_send(WorkerEvent::ReceivedWithdrawn {
                                peer_id,
                                remote_generation,
                                reason,
                            });
                        }
                    }
                }
            }
        }
    }
}

fn read_listen_addrs(lock: &Arc<RwLock<ListenAddresses>>) -> Vec<Multiaddr> {
    lock.read()
        .map(|la| la.iter().cloned().collect())
        .unwrap_or_default()
}

async fn broadcast_announcements(
    send_sockets: &[(Ipv4Addr, UdpSocket)],
    dest: SocketAddr,
    query_id: u16,
    local_peer_id: PeerId,
    listen_addrs: &[Multiaddr],
    ttl: Duration,
    generation: u64,
) {
    let ttl_secs = duration_to_ttl_secs(ttl).max(1);
    for (iface_ip, sock) in send_sockets {
        let iface_addrs = filter_addrs_for_iface(listen_addrs, *iface_ip);
        if iface_addrs.is_empty() {
            continue;
        }
        if let Some(pkt) = build_response_packet(
            query_id,
            local_peer_id,
            &iface_addrs,
            ttl_secs,
            Some(generation),
            false,
        ) {
            let _ = sock.send_to(&pkt, dest).await;
        }
    }
}

async fn send_goodbye_burst(local_peer_id: PeerId, withdrawn_gen: u64, listen_addrs: &[Multiaddr]) {
    let multicast_dest = SocketAddr::new(IpAddr::V4(IPV4_MDNS_MULTICAST), MDNS_PORT);
    let ifaces = active_non_loopback_ipv4_ifaces();

    let mut ephemeral_senders = Vec::new();
    for iface_ip in ifaces {
        if let Ok(sock) = create_send_socket(iface_ip) {
            let iface_addrs = filter_addrs_for_iface(listen_addrs, iface_ip);
            if let Some(pkt) =
                build_response_packet(0, local_peer_id, &iface_addrs, 0, Some(withdrawn_gen), true)
            {
                ephemeral_senders.push((sock, pkt));
            }
        }
    }

    for (sock, pkt) in &ephemeral_senders {
        let _ = sock.send_to(pkt, multicast_dest).await;
    }
    tokio::time::sleep(GOODBYE_BURST_DELAY).await;
    for (sock, pkt) in &ephemeral_senders {
        let _ = sock.send_to(pkt, multicast_dest).await;
    }
}

pub(crate) fn filter_addrs_for_iface(
    listen_addrs: &[Multiaddr],
    iface_ip: Ipv4Addr,
) -> Vec<Multiaddr> {
    let mut specific = Vec::new();
    let mut wildcard_ports = Vec::new();

    for addr in listen_addrs {
        let mut iter = addr.iter();
        match iter.next() {
            Some(Protocol::Ip4(ip)) if ip == iface_ip => {
                specific.push(addr.clone());
            }
            Some(Protocol::Ip4(ip)) if ip.is_unspecified() => {
                if let Some(Protocol::Tcp(port)) = iter.next() {
                    wildcard_ports.push(port);
                }
            }
            _ => {}
        }
    }

    if !specific.is_empty() {
        return specific;
    }

    wildcard_ports
        .into_iter()
        .map(|port| {
            Multiaddr::empty()
                .with(Protocol::Ip4(iface_ip))
                .with(Protocol::Tcp(port))
        })
        .collect()
}

pub(crate) fn build_query_packet() -> Vec<u8> {
    let Ok(name) = Name::from_ascii(SERVICE_NAME_FQDN) else {
        return Vec::new();
    };
    let mut msg = Message::new();
    msg.set_id(0);
    msg.set_message_type(MessageType::Query);
    msg.add_query(Query::query(name, RecordType::PTR));
    msg.to_vec().unwrap_or_default()
}

fn build_meta_discovery_packet(query_id: u16, ttl: Duration) -> Vec<u8> {
    let (Ok(meta_name), Ok(service_name)) = (
        Name::from_ascii(META_QUERY_SERVICE_FQDN),
        Name::from_ascii(SERVICE_NAME_FQDN),
    ) else {
        return Vec::new();
    };
    let mut msg = Message::new();
    msg.set_id(query_id);
    msg.set_message_type(MessageType::Response);
    msg.set_authoritative(true);
    let rec = Record::from_rdata(
        meta_name,
        duration_to_ttl_secs(ttl).max(1),
        RData::PTR(PTR(service_name)),
    );
    msg.add_answer(rec);
    msg.to_vec().unwrap_or_default()
}

pub(crate) fn build_response_packet(
    query_id: u16,
    peer_id: PeerId,
    addrs: &[Multiaddr],
    ttl_secs: u32,
    generation: Option<u64>,
    is_goodbye: bool,
) -> Option<Vec<u8>> {
    let service_name = Name::from_ascii(SERVICE_NAME_FQDN).ok()?;
    let short_tag: String = peer_id
        .to_base58()
        .chars()
        .filter(|c| c.is_ascii_alphanumeric())
        .take(20)
        .collect();
    let peer_instance = Name::from_ascii(format!("ss-{short_tag}.local.")).ok()?;

    let mut txt_strings = Vec::new();
    for addr in addrs {
        txt_strings.push(format!("{TXT_PREFIX_DNSADDR}{addr}/p2p/{peer_id}"));
    }
    txt_strings.push(format!("{TXT_PREFIX_SSPEER}{peer_id}"));
    if let Some(disc_gen) = generation {
        if is_goodbye {
            txt_strings.push(format!("{TXT_PREFIX_SSBYE}{disc_gen}"));
        } else {
            txt_strings.push(format!("{TXT_PREFIX_SSGEN}{disc_gen}"));
        }
    }

    let mut msg = Message::new();
    msg.set_id(query_id);
    msg.set_message_type(MessageType::Response);
    msg.set_authoritative(true);

    let mut ptr_rec = Record::from_rdata(
        service_name,
        ttl_secs,
        RData::PTR(PTR(peer_instance.clone())),
    );
    ptr_rec.set_dns_class(DNSClass::IN);
    msg.add_answer(ptr_rec);

    for entry in txt_strings {
        let mut txt_rec = Record::from_rdata(
            peer_instance.clone(),
            ttl_secs,
            RData::TXT(TXT::new(vec![entry])),
        );
        txt_rec.set_dns_class(DNSClass::IN);
        msg.add_additional(txt_rec);
    }

    msg.to_vec().ok()
}

pub(crate) fn parse_mdns_datagram(
    bytes: &[u8],
    from: SocketAddr,
    local_peer_id: PeerId,
) -> Option<ParsedMdnsPacket> {
    let msg = Message::from_vec(bytes).ok()?;
    let service_name = Name::from_ascii(SERVICE_NAME_FQDN).ok()?;
    let meta_name = Name::from_ascii(META_QUERY_SERVICE_FQDN).ok()?;

    if msg.message_type() == MessageType::Query {
        if msg.queries().iter().any(|q| q.name() == &service_name) {
            return Some(ParsedMdnsPacket::Query {
                is_meta: false,
                query_id: msg.id(),
            });
        }
        if msg.queries().iter().any(|q| q.name() == &meta_name) {
            return Some(ParsedMdnsPacket::Query {
                is_meta: true,
                query_id: msg.id(),
            });
        }
        return None;
    }

    for answer in msg.answers() {
        if answer.name() != &service_name {
            continue;
        }
        let RData::PTR(PTR(target_name)) = answer.data() else {
            continue;
        };

        let mut parsed_peer_id: Option<PeerId> = None;
        let mut addrs: Vec<Multiaddr> = Vec::new();
        let mut remote_generation: Option<u64> = None;
        let mut is_bye = answer.ttl() == 0;
        let mut min_ttl = answer.ttl();

        for rec in msg.additionals().iter().chain(msg.answers().iter()) {
            if rec.name() != target_name {
                continue;
            }
            let RData::TXT(txt) = rec.data() else {
                continue;
            };
            min_ttl = min_ttl.min(rec.ttl());
            if rec.ttl() == 0 {
                is_bye = true;
            }

            for raw_item in txt.iter() {
                let Ok(s) = std::str::from_utf8(raw_item) else {
                    continue;
                };
                if let Some(rest) = s.strip_prefix(TXT_PREFIX_DNSADDR) {
                    if let Ok(mut ma) = rest.parse::<Multiaddr>() {
                        if let Some(Protocol::P2p(pid)) = ma.pop() {
                            if parsed_peer_id.is_none() {
                                parsed_peer_id = Some(pid);
                            }
                            if parsed_peer_id == Some(pid) {
                                if let Some(translated) = translate_remote_addr(&ma, from.ip(), pid)
                                {
                                    if !addrs.contains(&translated) {
                                        addrs.push(translated);
                                    }
                                }
                            }
                        }
                    }
                } else if let Some(peer_txt) = s.strip_prefix(TXT_PREFIX_SSPEER) {
                    if parsed_peer_id.is_none() {
                        if let Ok(pid) = PeerId::from_str(peer_txt) {
                            parsed_peer_id = Some(pid);
                        }
                    }
                } else if let Some(gen_txt) = s.strip_prefix(TXT_PREFIX_SSGEN) {
                    if let Ok(g) = gen_txt.parse::<u64>() {
                        remote_generation = Some(g);
                    }
                } else if let Some(bye_txt) = s.strip_prefix(TXT_PREFIX_SSBYE) {
                    is_bye = true;
                    if let Ok(g) = bye_txt.parse::<u64>() {
                        remote_generation = Some(g);
                    }
                }
            }
        }

        let Some(peer_id) = parsed_peer_id else {
            continue;
        };
        if peer_id == local_peer_id {
            continue;
        }

        if is_bye || min_ttl == 0 {
            return Some(ParsedMdnsPacket::Withdrawn {
                peer_id,
                remote_generation,
                reason: "Received mDNS goodbye (TTL=0)".to_string(),
            });
        }

        if !addrs.is_empty() {
            return Some(ParsedMdnsPacket::Announced {
                peer_id,
                addrs,
                ttl_secs: min_ttl,
                remote_generation,
            });
        }
    }

    None
}

fn translate_remote_addr(addr: &Multiaddr, from_ip: IpAddr, peer_id: PeerId) -> Option<Multiaddr> {
    let mut parts = addr.iter();
    let translated_first = match parts.next()? {
        Protocol::Ip4(ip) if ip.is_unspecified() => Protocol::from(from_ip),
        Protocol::Ip4(ip) if ip.is_loopback() && !from_ip.is_loopback() => return None,
        other => other,
    };
    let mut out = Multiaddr::empty().with(translated_first);
    for p in parts {
        out = out.with(p);
    }
    out.with_p2p(peer_id).ok()
}

fn duration_to_ttl_secs(d: Duration) -> u32 {
    let secs = d.as_secs().saturating_add(u64::from(d.subsec_nanos() > 0));
    secs.min(u64::from(u32::MAX)) as u32
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn encodes_and_parses_active_announcement_and_goodbye_packet() {
        let sender = PeerId::random();
        let receiver = PeerId::random();
        let addr: Multiaddr = "/ip4/192.168.1.25/tcp/44110".parse().unwrap();
        let from: SocketAddr = "192.168.1.25:5353".parse().unwrap();

        let pkt =
            build_response_packet(0, sender, std::slice::from_ref(&addr), 15, Some(42), false)
                .unwrap();
        match parse_mdns_datagram(&pkt, from, receiver) {
            Some(ParsedMdnsPacket::Announced {
                peer_id,
                addrs,
                ttl_secs,
                remote_generation,
            }) => {
                assert_eq!(peer_id, sender);
                assert_eq!(ttl_secs, 15);
                assert_eq!(remote_generation, Some(42));
                assert_eq!(addrs.len(), 1);
                assert!(addrs[0].to_string().contains("/ip4/192.168.1.25/tcp/44110"));
            }
            other => panic!("Expected Announced packet, got {other:?}"),
        }

        // Loopback self packets must be ignored
        assert!(parse_mdns_datagram(&pkt, from, sender).is_none());

        let bye_pkt = build_response_packet(0, sender, &[], 0, Some(42), true).unwrap();
        match parse_mdns_datagram(&bye_pkt, from, receiver) {
            Some(ParsedMdnsPacket::Withdrawn {
                peer_id,
                remote_generation,
                ..
            }) => {
                assert_eq!(peer_id, sender);
                assert_eq!(remote_generation, Some(42));
            }
            other => panic!("Expected Withdrawn packet, got {other:?}"),
        }
    }

    #[test]
    fn filters_listen_addrs_per_interface_without_leaking_loopback() {
        let iface: Ipv4Addr = "192.168.1.10".parse().unwrap();
        let addrs: Vec<Multiaddr> = vec![
            "/ip4/127.0.0.1/tcp/5000".parse().unwrap(),
            "/ip4/192.168.1.10/tcp/5000".parse().unwrap(),
            "/ip4/172.17.0.1/tcp/5000".parse().unwrap(),
        ];
        let filtered = filter_addrs_for_iface(&addrs, iface);
        assert_eq!(filtered.len(), 1);
        assert_eq!(filtered[0].to_string(), "/ip4/192.168.1.10/tcp/5000");

        let wildcard: Vec<Multiaddr> = vec!["/ip4/0.0.0.0/tcp/5001".parse().unwrap()];
        let resolved = filter_addrs_for_iface(&wildcard, iface);
        assert_eq!(resolved.len(), 1);
        assert_eq!(resolved[0].to_string(), "/ip4/192.168.1.10/tcp/5001");
    }
}
