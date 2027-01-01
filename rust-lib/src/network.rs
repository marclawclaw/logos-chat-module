//! The network an `init` asks for: one of Logos' own, by its preset's name, or a
//! private one that a community runs, with its own nodes and contact directory.
//!
//! Each private network has a directory of its own, with other accounts and
//! chats. So nothing of an account reaches a network it wasn't made on: not its
//! address, nor the topics it listens to, which a Store node is asked for.

use std::path::{Path, PathBuf};

use crate::PrivateNetwork;

/// The longest id of a private network, which names a directory.
const MAX_ID: usize = 64;

/// How many shards a cluster can have.
const MAX_SHARDS: i64 = 1024;

#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Network {
    Preset(String),
    Private(Private),
}

/// A [`PrivateNetwork`] that was checked.
#[derive(Clone, PartialEq)]
pub(crate) struct Private(PrivateNetwork);

/// Without the addresses, which are for members only.
impl std::fmt::Debug for Private {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("Private").field(&self.0.id).finish()
    }
}

impl Network {
    /// What `ChatConfig.private_network` and `ChatConfig.delivery_preset` ask for.
    pub(crate) fn from_config(
        preset: Option<&str>,
        private: Option<PrivateNetwork>,
    ) -> Result<Self, String> {
        let preset = preset.unwrap_or_default();
        match private {
            Some(_) if !preset.is_empty() => {
                Err("give either delivery_preset or private_network".into())
            }
            Some(private) => Private::new(private).map(Self::Private),
            None if preset.is_empty() => Ok(Self::Preset("logos.test".into())),
            None => Ok(Self::Preset(preset.into())),
        }
    }

    pub(crate) fn private(&self) -> Option<&Private> {
        match self {
            Self::Private(private) => Some(private),
            Self::Preset(_) => None,
        }
    }

    /// The id of a private network, empty for one of Logos' own.
    pub(crate) fn id(&self) -> &str {
        self.private().map_or("", |private| &private.0.id)
    }

    /// Where the accounts of this network live.
    pub(crate) fn dir(&self, instance_dir: &Path) -> PathBuf {
        match self {
            Self::Preset(_) => instance_dir.to_owned(),
            Self::Private(private) => instance_dir.join("networks").join(&private.0.id),
        }
    }
}

impl Private {
    fn new(network: PrivateNetwork) -> Result<Self, String> {
        let refuse = |why: &str| Err(format!("private_network: {why}"));
        let id = &network.id;
        let plain = |c: u8| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'-';
        if id.is_empty() || id.len() > MAX_ID || !id.bytes().all(plain) {
            return refuse("id must be 1 to 64 of a-z, 0-9 and -");
        }
        if !(1..=i64::from(u16::MAX)).contains(&network.cluster_id) {
            return refuse("cluster_id must be 1 to 65535");
        }
        if !(1..=MAX_SHARDS).contains(&network.shards) {
            return refuse("shards must be 1 to 1024");
        }
        let multiaddr = |node: &String| node.starts_with('/') && node.contains("/p2p/");
        if network.entry_nodes.is_empty()
            || !network.entry_nodes.iter().all(multiaddr)
            || !multiaddr(&network.store_node)
        {
            return refuse("entry_nodes and store_node must be multiaddrs that end in a peer id");
        }
        if !["http://", "https://"]
            .iter()
            .any(|scheme| network.directory.starts_with(scheme))
        {
            return refuse("directory must be an http or https URL");
        }
        Ok(Self(network))
    }

    pub(crate) fn directory(&self) -> &str {
        &self.0.directory
    }

    /// The `createNode` config of a member's node. It knows nobody but the nodes
    /// it is given, and looks for no others.
    pub(crate) fn node_config(&self) -> serde_json::Value {
        let network = &self.0;
        serde_json::json!({
            "mode": "Core",
            "messagingOverrides": {
                "logLevel": "ERROR",
                "clusterId": network.cluster_id,
                "numShardsInCluster": network.shards,
                "entryNodes": network.entry_nodes,
                "storenode": network.store_node,
                "discv5Discovery": false,
                "nat": "none",
                "anonymityLevel": "None",
            },
        })
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    const NODE: &str = "/ip4/203.0.113.10/tcp/60000/p2p/16Uiu2";

    pub(crate) fn family() -> PrivateNetwork {
        PrivateNetwork {
            id: "f00d".into(),
            cluster_id: 31234,
            shards: 8,
            entry_nodes: vec![NODE.into()],
            store_node: NODE.into(),
            directory: "http://203.0.113.10:8080/secret".into(),
        }
    }

    #[test]
    fn without_a_wish_it_is_logos_test() {
        for preset in [None, Some("")] {
            let network = Network::from_config(preset, None).unwrap();
            assert_eq!(network, Network::Preset("logos.test".into()));
            assert_eq!(network.dir(Path::new("/i")), Path::new("/i"));
        }
    }

    #[test]
    fn a_private_network_has_accounts_of_its_own() {
        let network = Network::from_config(None, Some(family())).unwrap();
        assert_eq!(network.id(), "f00d");
        assert_eq!(network.dir(Path::new("/i")), Path::new("/i/networks/f00d"));
    }

    #[test]
    fn two_networks_at_once_are_refused() {
        assert!(Network::from_config(Some("logos.dev"), Some(family())).is_err());
    }

    #[test]
    fn a_private_network_that_makes_no_sense_is_refused() {
        type Spoil = fn(&mut PrivateNetwork);
        let spoils: [Spoil; 10] = [
            |n| n.id = String::new(),
            |n| n.id = "../accounts".into(),
            |n| n.id = "F00D".into(),
            |n| n.cluster_id = 0,
            |n| n.cluster_id = 65536,
            |n| n.shards = 0,
            |n| n.entry_nodes.clear(),
            |n| n.entry_nodes.push("203.0.113.10:60000".into()),
            |n| n.store_node.clear(),
            |n| n.directory = "file:///etc".into(),
        ];
        for (nth, spoil) in spoils.into_iter().enumerate() {
            let mut network = family();
            spoil(&mut network);
            assert!(
                Network::from_config(None, Some(network)).is_err(),
                "spoil {nth}"
            );
        }
    }

    #[test]
    fn what_is_printed_of_a_private_network_keeps_its_directory_to_itself() {
        let network = Network::from_config(None, Some(family())).unwrap();
        assert!(!format!("{network:?}").contains("secret"));
    }
}
