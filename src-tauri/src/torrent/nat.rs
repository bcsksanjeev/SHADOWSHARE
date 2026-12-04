use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, UdpSocket};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PortMappingRecord {
    pub protocol: String,  // "UPnP IGD" | "NAT-PMP" | "PCP"
    pub transport: String, // "TCP" | "UDP"
    pub internal_port: u16,
    pub external_port: u16,
    pub gateway: String,
    pub expires_at_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NatTraversalReport {
    pub overall_status: String,
    pub statuses: Vec<String>,
    pub tcp_status: String,
    pub udp_status: String,
    pub port_mapping_protocol: Option<String>,
    pub port_mapping_status: String,
    pub tcp_mapped: bool,
    pub udp_mapped: bool,
    pub cgnat_suspected: bool,
    pub restricted_nat_detected: bool,
    pub ipv6_available: bool,
    pub ipv6_global_address: Option<String>,
    pub external_ipv4: Option<String>,
    pub router_wan_ip: Option<String>,
    pub active_mappings: Vec<PortMappingRecord>,
    pub last_checked_at_ms: Option<u64>,
}

impl Default for NatTraversalReport {
    fn default() -> Self {
        Self {
            overall_status: "Checking network".to_string(),
            statuses: Vec::new(),
            tcp_status: "NAT status unknown".to_string(),
            udp_status: "NAT status unknown".to_string(),
            port_mapping_protocol: None,
            port_mapping_status: "Port mapping unknown".to_string(),
            tcp_mapped: false,
            udp_mapped: false,
            cgnat_suspected: false,
            restricted_nat_detected: false,
            ipv6_available: false,
            ipv6_global_address: None,
            external_ipv4: None,
            router_wan_ip: None,
            active_mappings: Vec::new(),
            last_checked_at_ms: None,
        }
    }
}

fn now_epoch_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

pub fn is_globally_routable_ipv6(addr: Ipv6Addr) -> bool {
    if addr.is_loopback() || addr.is_unspecified() || addr.is_multicast() {
        return false;
    }
    let seg0 = addr.segments()[0];
    // Reject link-local (fe80::/10) and ULA (fc00::/7) and documentation (2001:db8::/32)
    if (seg0 & 0xffc0) == 0xfe80 || (seg0 & 0xfe00) == 0xfc00 {
        return false;
    }
    if seg0 == 0x2001 && addr.segments()[1] == 0x0db8 {
        return false;
    }
    // Global unicast is 2000::/3
    (seg0 & 0xe000) == 0x2000
}

pub fn is_cgnat_or_private_ipv4(ip: Ipv4Addr) -> bool {
    let oct = ip.octets();
    // 100.64.0.0/10 (RFC 6598 CGNAT)
    let is_cgnat = oct[0] == 100 && (64..=127).contains(&oct[1]);
    is_cgnat || ip.is_private() || ip.is_loopback() || ip.is_link_local()
}

pub fn detect_global_ipv6_address() -> Option<Ipv6Addr> {
    let sock = UdpSocket::bind("[::]:0").ok()?;
    sock.connect("[2606:4700:4700::1111]:80").ok()?;
    match sock.local_addr().ok()?.ip() {
        IpAddr::V6(v6) if is_globally_routable_ipv6(v6) => Some(v6),
        _ => None,
    }
}

pub fn detect_local_ipv4_for_gateway(gateway: Ipv4Addr) -> Option<Ipv4Addr> {
    let sock = UdpSocket::bind("0.0.0.0:0").ok()?;
    sock.connect(SocketAddr::from((gateway, 5351))).ok()?;
    match sock.local_addr().ok()?.ip() {
        IpAddr::V4(v4) if !v4.is_loopback() && !v4.is_unspecified() => Some(v4),
        _ => None,
    }
}

pub fn discover_default_gateway_ipv4() -> Option<Ipv4Addr> {
    #[cfg(target_os = "windows")]
    {
        if let Ok(output) = std::process::Command::new("route")
            .args(["PRINT", "0.0.0.0"])
            .output()
        {
            let text = String::from_utf8_lossy(&output.stdout);
            for line in text.lines() {
                let parts: Vec<&str> = line.split_whitespace().collect();
                if parts.len() >= 4 && parts[0] == "0.0.0.0" && parts[1] == "0.0.0.0" {
                    if let Ok(gw) = parts[2].parse::<Ipv4Addr>() {
                        if !gw.is_unspecified() {
                            return Some(gw);
                        }
                    }
                }
            }
        }
    }

    #[cfg(target_os = "linux")]
    {
        if let Ok(contents) = std::fs::read_to_string("/proc/net/route") {
            for line in contents.lines().skip(1) {
                let cols: Vec<&str> = line.split_whitespace().collect();
                if cols.len() >= 3 && cols[1] == "00000000" {
                    if let Ok(raw) = u32::from_str_radix(cols[2], 16) {
                        let gw = Ipv4Addr::from(raw.to_le_bytes());
                        if !gw.is_unspecified() {
                            return Some(gw);
                        }
                    }
                }
            }
        }
    }

    None
}

/// Attempts NAT-PMP (RFC 6886) external address + TCP & UDP port mapping on gateway:5351.
pub fn try_nat_pmp_map(
    gateway: Ipv4Addr,
    port: u16,
    lifetime_secs: u32,
) -> (Option<Ipv4Addr>, Vec<PortMappingRecord>) {
    let mut mappings = Vec::new();
    let Ok(sock) = UdpSocket::bind("0.0.0.0:0") else {
        return (None, mappings);
    };
    let _ = sock.set_read_timeout(Some(Duration::from_millis(1200)));
    let target = SocketAddr::from((gateway, 5351));

    // 1. External address request: [0, 0]
    let mut wan_ip = None;
    if sock.send_to(&[0u8, 0u8], target).is_ok() {
        let mut buf = [0u8; 32];
        if let Ok((n, _)) = sock.recv_from(&mut buf) {
            if n >= 12 && buf[0] == 0 && buf[1] == 128 && buf[2] == 0 && buf[3] == 0 {
                wan_ip = Some(Ipv4Addr::new(buf[8], buf[9], buf[10], buf[11]));
            }
        }
    }

    // 2. Map UDP (opcode 1) and TCP (opcode 2)
    let now = now_epoch_ms();
    for (opcode, transport) in [(1u8, "UDP"), (2u8, "TCP")] {
        let mut req = [0u8; 12];
        req[0] = 0;
        req[1] = opcode;
        req[4..6].copy_from_slice(&port.to_be_bytes());
        req[6..8].copy_from_slice(&port.to_be_bytes());
        req[8..12].copy_from_slice(&lifetime_secs.to_be_bytes());
        if sock.send_to(&req, target).is_ok() {
            let mut buf = [0u8; 32];
            if let Ok((n, _)) = sock.recv_from(&mut buf) {
                if n >= 16 && buf[0] == 0 && buf[1] == (128 + opcode) && buf[2] == 0 && buf[3] == 0
                {
                    let ext_port = u16::from_be_bytes([buf[10], buf[11]]);
                    let granted_life = u32::from_be_bytes([buf[12], buf[13], buf[14], buf[15]]);
                    if ext_port > 0 && (lifetime_secs == 0 || granted_life > 0) {
                        mappings.push(PortMappingRecord {
                            protocol: "NAT-PMP".to_string(),
                            transport: transport.to_string(),
                            internal_port: port,
                            external_port: ext_port,
                            gateway: gateway.to_string(),
                            expires_at_ms: now.saturating_add((granted_life as u64) * 1000),
                        });
                    }
                }
            }
        }
    }

    (wan_ip, mappings)
}

/// Attempts PCP (RFC 6887) MAP request for TCP (proto 6) and UDP (proto 17) on gateway:5351.
pub fn try_pcp_map(
    gateway: Ipv4Addr,
    local_ip: Ipv4Addr,
    port: u16,
    lifetime_secs: u32,
) -> (Option<Ipv4Addr>, Vec<PortMappingRecord>) {
    let mut mappings = Vec::new();
    let Ok(sock) = UdpSocket::bind("0.0.0.0:0") else {
        return (None, mappings);
    };
    let _ = sock.set_read_timeout(Some(Duration::from_millis(1200)));
    let target = SocketAddr::from((gateway, 5351));
    let mut wan_ip = None;
    let now = now_epoch_ms();

    for (proto, transport) in [(6u8, "TCP"), (17u8, "UDP")] {
        let mut req = [0u8; 60];
        req[0] = 2; // PCP version 2
        req[1] = 1; // MAP opcode
        req[4..8].copy_from_slice(&lifetime_secs.to_be_bytes());
        // Client IPv4-mapped IPv6 address (::ffff:a.b.c.d)
        req[18] = 0xff;
        req[19] = 0xff;
        req[20..24].copy_from_slice(&local_ip.octets());
        // Mapping nonce (12 bytes)
        let nonce = now.to_le_bytes();
        req[24..32].copy_from_slice(&nonce);
        req[32] = proto;
        req[36] = proto;
        req[40..42].copy_from_slice(&port.to_be_bytes());
        req[42..44].copy_from_slice(&port.to_be_bytes());

        if sock.send_to(&req, target).is_ok() {
            let mut buf = [0u8; 80];
            if let Ok((n, _)) = sock.recv_from(&mut buf) {
                if n >= 60 && buf[0] == 2 && buf[1] == 129 && buf[3] == 0 {
                    let granted_life = u32::from_be_bytes([buf[4], buf[5], buf[6], buf[7]]);
                    let ext_port = u16::from_be_bytes([buf[42], buf[43]]);
                    if buf[54] == 0xff && buf[55] == 0xff {
                        wan_ip = Some(Ipv4Addr::new(buf[56], buf[57], buf[58], buf[59]));
                    }
                    if ext_port > 0 && (lifetime_secs == 0 || granted_life > 0) {
                        mappings.push(PortMappingRecord {
                            protocol: "PCP".to_string(),
                            transport: transport.to_string(),
                            internal_port: port,
                            external_port: ext_port,
                            gateway: gateway.to_string(),
                            expires_at_ms: now.saturating_add((granted_life as u64) * 1000),
                        });
                    }
                }
            }
        }
    }

    (wan_ip, mappings)
}

/// Attempts UPnP IGD SSDP discovery + SOAP AddPortMapping for TCP & UDP.
pub async fn try_upnp_igd_map(
    local_ip: Ipv4Addr,
    port: u16,
    lease_secs: u32,
) -> (Option<Ipv4Addr>, Vec<PortMappingRecord>, Option<String>) {
    let location = tokio::task::spawn_blocking(|| {
        let sock = UdpSocket::bind("0.0.0.0:0").ok()?;
        let _ = sock.set_read_timeout(Some(Duration::from_millis(1600)));
        let msg = b"M-SEARCH * HTTP/1.1\r\nHOST: 239.255.255.250:1900\r\nMAN: \"ssdp:discover\"\r\nMX: 1\r\nST: urn:schemas-upnp-org:device:InternetGatewayDevice:1\r\n\r\n";
        sock.send_to(msg, "239.255.255.250:1900").ok()?;
        let mut buf = [0u8; 2048];
        let (n, _) = sock.recv_from(&mut buf).ok()?;
        let text = String::from_utf8_lossy(&buf[..n]);
        for line in text.lines() {
            if let Some(rest) = line.strip_prefix("LOCATION:").or_else(|| line.strip_prefix("location:")) {
                return Some(rest.trim().to_string());
            }
        }
        None
    })
    .await
    .ok()
    .flatten();

    let Some(loc_url) = location else {
        return (None, Vec::new(), None);
    };

    let Some((host_port, desc_path)) = parse_http_url(&loc_url) else {
        return (None, Vec::new(), None);
    };

    let Ok(desc_xml) = http_get_text(&host_port, &desc_path).await else {
        return (None, Vec::new(), None);
    };

    let Some((service_type, control_path)) = extract_upnp_control_url(&desc_xml) else {
        return (None, Vec::new(), None);
    };

    let mut wan_ip = None;
    let get_ip_body = format!(
        "<?xml version=\"1.0\"?><s:Envelope xmlns:s=\"http://schemas.xmlsoap.org/soap/envelope/\" s:encodingStyle=\"http://schemas.xmlsoap.org/soap/encoding/\"><s:Body><u:GetExternalIPAddress xmlns:u=\"{service_type}\"></u:GetExternalIPAddress></s:Body></s:Envelope>"
    );
    if let Ok(resp) = http_post_soap(
        &host_port,
        &control_path,
        &format!("\"{service_type}#GetExternalIPAddress\""),
        &get_ip_body,
    )
    .await
    {
        if let Some(ip_str) = extract_xml_tag(&resp, "NewExternalIPAddress") {
            wan_ip = ip_str.trim().parse::<Ipv4Addr>().ok();
        }
    }

    let mut mappings = Vec::new();
    let now = now_epoch_ms();
    for transport in ["TCP", "UDP"] {
        let add_body = format!(
            "<?xml version=\"1.0\"?><s:Envelope xmlns:s=\"http://schemas.xmlsoap.org/soap/envelope/\" s:encodingStyle=\"http://schemas.xmlsoap.org/soap/encoding/\"><s:Body><u:AddPortMapping xmlns:u=\"{service_type}\"><NewRemoteHost></NewRemoteHost><NewExternalPort>{port}</NewExternalPort><NewProtocol>{transport}</NewProtocol><NewInternalPort>{port}</NewInternalPort><NewInternalClient>{local_ip}</NewInternalClient><NewEnabled>1</NewEnabled><NewPortMappingDescription>SHADOWSHARE</NewPortMappingDescription><NewLeaseDuration>{lease_secs}</NewLeaseDuration></u:AddPortMapping></s:Body></s:Envelope>"
        );
        if let Ok(resp) = http_post_soap(
            &host_port,
            &control_path,
            &format!("\"{service_type}#AddPortMapping\""),
            &add_body,
        )
        .await
        {
            if resp.contains("200 OK") || resp.contains("AddPortMappingResponse") {
                mappings.push(PortMappingRecord {
                    protocol: "UPnP IGD".to_string(),
                    transport: transport.to_string(),
                    internal_port: port,
                    external_port: port,
                    gateway: host_port.clone(),
                    expires_at_ms: now.saturating_add((lease_secs as u64) * 1000),
                });
            }
        }
    }

    (
        wan_ip,
        mappings,
        Some(format!("{host_port}|{service_type}|{control_path}")),
    )
}

pub async fn remove_port_mappings(
    gateway: Option<Ipv4Addr>,
    local_ip: Option<Ipv4Addr>,
    upnp_control: Option<&str>,
    mappings: &[PortMappingRecord],
) {
    if mappings.is_empty() {
        return;
    }

    for mapping in mappings {
        match mapping.protocol.as_str() {
            "NAT-PMP" => {
                if let Some(gw) = gateway {
                    let _ = try_nat_pmp_map(gw, mapping.internal_port, 0);
                }
            }
            "PCP" => {
                if let (Some(gw), Some(lip)) = (gateway, local_ip) {
                    let _ = try_pcp_map(gw, lip, mapping.internal_port, 0);
                }
            }
            "UPnP IGD" => {
                if let Some(ctrl) = upnp_control {
                    let parts: Vec<&str> = ctrl.splitn(3, '|').collect();
                    if parts.len() == 3 {
                        let (host_port, service_type, control_path) =
                            (parts[0], parts[1], parts[2]);
                        let del_body = format!(
                            "<?xml version=\"1.0\"?><s:Envelope xmlns:s=\"http://schemas.xmlsoap.org/soap/envelope/\" s:encodingStyle=\"http://schemas.xmlsoap.org/soap/encoding/\"><s:Body><u:DeletePortMapping xmlns:u=\"{service_type}\"><NewRemoteHost></NewRemoteHost><NewExternalPort>{}</NewExternalPort><NewProtocol>{}</NewProtocol></u:DeletePortMapping></s:Body></s:Envelope>",
                            mapping.external_port, mapping.transport
                        );
                        let _ = http_post_soap(
                            host_port,
                            control_path,
                            &format!("\"{service_type}#DeletePortMapping\""),
                            &del_body,
                        )
                        .await;
                    }
                }
            }
            _ => {}
        }
    }
}

fn parse_http_url(url: &str) -> Option<(String, String)> {
    let rest = url.strip_prefix("http://")?;
    match rest.find('/') {
        Some(idx) => Some((rest[..idx].to_string(), rest[idx..].to_string())),
        None => Some((rest.to_string(), "/".to_string())),
    }
}

fn extract_upnp_control_url(xml: &str) -> Option<(String, String)> {
    for st in [
        "urn:schemas-upnp-org:service:WANIPConnection:2",
        "urn:schemas-upnp-org:service:WANIPConnection:1",
        "urn:schemas-upnp-org:service:WANPPPConnection:1",
    ] {
        if let Some(pos) = xml.find(st) {
            let slice = &xml[pos..];
            if let Some(ctrl) = extract_xml_tag(slice, "controlURL") {
                let path = if ctrl.starts_with('/') {
                    ctrl
                } else {
                    format!("/{ctrl}")
                };
                return Some((st.to_string(), path));
            }
        }
    }
    None
}

fn extract_xml_tag(xml: &str, tag: &str) -> Option<String> {
    let open = format!("<{tag}>");
    let close = format!("</{tag}>");
    let start = xml.find(&open)? + open.len();
    let end = xml[start..].find(&close)? + start;
    Some(xml[start..end].trim().to_string())
}

async fn http_get_text(host_port: &str, path: &str) -> std::io::Result<String> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut stream = tokio::time::timeout(
        Duration::from_secs(3),
        tokio::net::TcpStream::connect(host_port),
    )
    .await
    .map_err(|_| std::io::Error::new(std::io::ErrorKind::TimedOut, "connect timeout"))??;
    let req = format!("GET {path} HTTP/1.1\r\nHost: {host_port}\r\nConnection: close\r\n\r\n");
    stream.write_all(req.as_bytes()).await?;
    let mut out = String::new();
    stream.read_to_string(&mut out).await?;
    Ok(out)
}

async fn http_post_soap(
    host_port: &str,
    path: &str,
    soap_action: &str,
    body: &str,
) -> std::io::Result<String> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut stream = tokio::time::timeout(
        Duration::from_secs(3),
        tokio::net::TcpStream::connect(host_port),
    )
    .await
    .map_err(|_| std::io::Error::new(std::io::ErrorKind::TimedOut, "connect timeout"))??;
    let req = format!(
        "POST {path} HTTP/1.1\r\nHost: {host_port}\r\nContent-Type: text/xml; charset=\"utf-8\"\r\nSOAPACTION: {soap_action}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(req.as_bytes()).await?;
    let mut out = String::new();
    stream.read_to_string(&mut out).await?;
    Ok(out)
}
