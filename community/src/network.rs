//! Which network this is. Made once, at the first start, and the same from then on.

use std::fmt::Write;
use std::io;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

use serde::{Deserialize, Serialize};

use crate::Result;
use crate::data_dir::{self, DataDir};

/// How many shards the messages are spread over. Members and the node have to
/// agree on it.
pub const SHARDS: u16 = 8;

/// The lowest cluster id to pick. Logos' public networks are below it.
const FIRST_CLUSTER_ID: u16 = 1024;

const NODE_PORT: u16 = 60000;
const DIRECTORY_PORT: u16 = 8080;

/// What the command line gave. The rest stays as it was saved.
#[derive(Debug, Default)]
pub struct Given {
    pub name: Option<String>,
    pub address: Option<String>,
    pub node_port: Option<u16>,
    pub directory_port: Option<u16>,
    /// Empty to go back to the directory's own port.
    pub directory_url: Option<String>,
}

/// Not `Debug`, as it holds secrets.
#[derive(Serialize, Deserialize)]
pub struct Network {
    pub id: String,
    pub name: String,
    pub cluster_id: u16,
    /// The node's private key, in hex.
    pub node_key: String,
    /// What a request to the directory has to name first.
    pub directory_token: String,
    pub address: Address,
    pub node_port: u16,
    pub directory_port: u16,
    /// Where members reach the directory if not at its own port, as behind a proxy.
    pub directory_url: Option<String>,
}

/// Where members reach this machine.
#[derive(Clone, Serialize, Deserialize)]
#[serde(untagged)]
pub enum Address {
    Ip(IpAddr),
    Host(String),
}

/// The content of `invitation.json`. The chat app reads exactly this.
#[derive(Serialize)]
struct Invitation<'a> {
    phi_chat_network: u8,
    id: &'a str,
    name: &'a str,
    cluster_id: u16,
    shards: u16,
    entry_nodes: [&'a str; 1],
    store_node: &'a str,
    directory: String,
}

impl Network {
    /// The network kept in `data`, changed to what was `given`. The first time it
    /// is a new one.
    pub fn open(data: &DataDir, given: Given) -> Result<Self> {
        let name = given.name.as_deref().map(valid_name).transpose()?;
        let address = given.address.as_deref().map(Address::parse).transpose()?;
        let directory_url = given.directory_url.as_deref().map(valid_url).transpose()?;

        let mut network = match (Self::saved(data)?, &name, &address) {
            (Some(saved), _, _) => saved,
            (None, Some(name), Some(address)) => Self::new(name, address)?,
            (None, _, _) => return Err("the first start needs --name and --address".into()),
        };
        if let Some(name) = name {
            network.name = name;
        }
        if let Some(address) = address {
            network.address = address;
        }
        if let Some(port) = given.node_port {
            network.node_port = port;
        }
        if let Some(port) = given.directory_port {
            network.directory_port = port;
        }
        if let Some(url) = directory_url {
            network.directory_url = url;
        }
        if network.node_port == network.directory_port {
            return Err("--node-port and --directory-port have to differ".into());
        }

        let path = data.network_file();
        data_dir::write(&path, &serde_json::to_vec_pretty(&network)?)
            .map_err(|e| format!("can't write {}: {e}", path.display()))?;
        Ok(network)
    }

    fn saved(data: &DataDir) -> Result<Option<Self>> {
        let path = data.network_file();
        match std::fs::read(&path) {
            // A new one in its place would shut every member out.
            Ok(saved) => Ok(Some(serde_json::from_slice(&saved).map_err(|e| {
                format!(
                    "{} is damaged, put it back from a backup: {e}",
                    path.display()
                )
            })?)),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(format!("can't read {}: {e}", path.display()).into()),
        }
    }

    fn new(name: &str, address: &Address) -> Result<Self> {
        let choices = u32::from(u16::MAX - FIRST_CLUSTER_ID) + 1;
        let offset = u32::from_le_bytes(random()?) % choices;
        Ok(Self {
            id: hex(&random::<16>()?),
            name: name.to_owned(),
            cluster_id: FIRST_CLUSTER_ID + offset as u16,
            node_key: hex(&random::<32>()?),
            directory_token: hex(&random::<16>()?),
            address: address.clone(),
            node_port: NODE_PORT,
            directory_port: DIRECTORY_PORT,
            directory_url: None,
        })
    }

    /// Where the node takes connections: at every address of this machine.
    pub fn listen_address(&self) -> IpAddr {
        match self.address {
            Address::Ip(IpAddr::V6(_)) => Ipv6Addr::UNSPECIFIED.into(),
            _ => Ipv4Addr::UNSPECIFIED.into(),
        }
    }

    /// Where members reach the node, without its peer id.
    pub fn node_address(&self) -> String {
        let port = self.node_port;
        match &self.address {
            Address::Ip(IpAddr::V4(ip)) => format!("/ip4/{ip}/tcp/{port}"),
            Address::Ip(IpAddr::V6(ip)) => format!("/ip6/{ip}/tcp/{port}"),
            Address::Host(host) => format!("/dns4/{host}/tcp/{port}"),
        }
    }

    /// The line of JSON that lets somebody join, given the node's `peer_id`.
    pub fn invitation(&self, peer_id: &str) -> Result<String> {
        let node = format!("{}/p2p/{peer_id}", self.node_address());
        Ok(serde_json::to_string(&Invitation {
            phi_chat_network: 1,
            id: &self.id,
            name: &self.name,
            cluster_id: self.cluster_id,
            shards: SHARDS,
            entry_nodes: [&node],
            store_node: &node,
            directory: self.directory(),
        })?)
    }

    fn directory(&self) -> String {
        let port = self.directory_port;
        let at = match (&self.directory_url, &self.address) {
            (Some(url), _) => url.clone(),
            (None, Address::Ip(IpAddr::V6(ip))) => format!("http://[{ip}]:{port}"),
            (None, Address::Ip(ip)) => format!("http://{ip}:{port}"),
            (None, Address::Host(host)) => format!("http://{host}:{port}"),
        };
        format!("{at}/{}", self.directory_token)
    }
}

impl Address {
    fn parse(text: &str) -> Result<Self> {
        match text.parse::<IpAddr>() {
            Ok(ip) if ip.is_unspecified() => Err(format!(
                "--address is where members reach this machine, and nobody can reach {ip}"
            )
            .into()),
            Ok(ip) => Ok(Self::Ip(ip)),
            Err(_) if is_host_name(text) => Ok(Self::Host(text.to_owned())),
            Err(_) => Err(
                "--address takes a host name or an IP address alone, such as chat.example.org"
                    .into(),
            ),
        }
    }
}

fn is_host_name(text: &str) -> bool {
    let label = |label: &str| {
        (1..=63).contains(&label.len())
            && !label.starts_with('-')
            && !label.ends_with('-')
            && label
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-')
    };
    // No top-level domain is a number, so 192.168.1 is a mistyped IP address.
    let numeric = |label: &str| label.bytes().all(|b| b.is_ascii_digit());
    text.len() <= 253 && text.split('.').all(label) && !text.rsplit('.').next().is_some_and(numeric)
}

fn valid_name(name: &str) -> Result<String> {
    let name = name.trim();
    // Line breaks and text-direction overrides would change the text that the
    // chat app shows around the name.
    let moves_text = |c: char| {
        c.is_control()
            || matches!(c, '\u{2028}' | '\u{2029}' | '\u{202A}'..='\u{202E}' | '\u{2066}'..='\u{2069}')
    };
    if !(1..=64).contains(&name.chars().count()) {
        return Err("--name takes 1 to 64 characters".into());
    }
    if name.chars().any(moves_text) {
        return Err(
            "--name can't hold line breaks, control characters or text-direction overrides".into(),
        );
    }
    Ok(name.to_owned())
}

fn valid_url(url: &str) -> Result<Option<String>> {
    if url.is_empty() {
        return Ok(None);
    }
    let url = url.trim_end_matches('/');
    let plain = |b: u8| b.is_ascii_graphic() && !matches!(b, b'?' | b'#' | b'@');
    match url.strip_prefix("https://").or(url.strip_prefix("http://")) {
        Some(rest) if !rest.is_empty() && rest.bytes().all(plain) => Ok(Some(url.to_owned())),
        _ => Err("--directory-url takes a URL such as https://chat.example.org".into()),
    }
}

fn random<const N: usize>() -> Result<[u8; N]> {
    let mut bytes = [0; N];
    getrandom::getrandom(&mut bytes)?;
    Ok(bytes)
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().fold(String::new(), |mut text, byte| {
        let _ = write!(text, "{byte:02x}");
        text
    })
}
