//! What a start makes and what a later one finds.

use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;

use phi_community_server::Result;
use phi_community_server::data_dir::DataDir;
use phi_community_server::network::{Given, Network};
use tempfile::TempDir;

const PEER_ID: &str = "16Uiu2HAm";

fn start(folder: &Path, given: Given) -> Result<Network> {
    Network::open(&DataDir::open(folder)?, given)
}

fn first(name: &str, address: &str) -> Given {
    Given {
        name: Some(name.to_owned()),
        address: Some(address.to_owned()),
        ..Given::default()
    }
}

fn refused(folder: &Path, given: Given) -> bool {
    start(folder, given).is_err()
}

/// All that makes two networks the same, for members and for the node.
fn identity(network: &Network) -> (String, String) {
    let invitation = network.invitation(PEER_ID).unwrap();
    (invitation, network.node_key.clone())
}

#[test]
fn a_network_stays_the_same_after_its_first_start() {
    let folder = TempDir::new().unwrap();
    let data = folder.path().join("new/data");
    assert!(refused(&data, Given::default()), "no name and no address");
    let made = start(&data, first("Royer family", "chat.example.org")).unwrap();
    let again = start(&data, Given::default()).unwrap();
    assert_eq!(identity(&again), identity(&made));
    let again = start(&data, first("Royer family", "chat.example.org")).unwrap();
    assert_eq!(identity(&again), identity(&made));
}

#[test]
fn each_network_is_its_own() {
    let folder = TempDir::new().unwrap();
    let networks: Vec<Network> = (0..20)
        .map(|n| start(&folder.path().join(n.to_string()), first("Family", "a.org")).unwrap())
        .collect();
    let hex = |text: &str, length: usize| {
        text.len() == length && text.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
    };
    for network in &networks {
        assert!(hex(&network.id, 32));
        assert!(hex(&network.directory_token, 32));
        assert!(hex(&network.node_key, 64));
        assert!(network.cluster_id >= 1024);
    }
    for secret in [
        |n: &Network| n.id.clone(),
        |n: &Network| n.directory_token.clone(),
        |n: &Network| n.node_key.clone(),
    ] {
        let mut all: Vec<String> = networks.iter().map(secret).collect();
        all.sort();
        all.dedup();
        assert_eq!(all.len(), networks.len());
    }
}

#[test]
fn the_invitation_has_the_form_the_chat_app_reads() {
    let folder = TempDir::new().unwrap();
    let invitation = |given: Given| {
        let network = start(folder.path(), given).unwrap();
        let invitation = network.invitation(PEER_ID).unwrap();
        let replaced = invitation
            .replace(&network.id, "ID")
            .replace(&network.directory_token, "TOKEN");
        replaced.replace(&format!(":{},", network.cluster_id), ":CLUSTER,")
    };
    assert_eq!(
        invitation(first(" Royer \"family\" ", "chat.example.org")),
        r#"{"phi_chat_network":1,"id":"ID","name":"Royer \"family\"","cluster_id":CLUSTER,"shards":8,"entry_nodes":["/dns4/chat.example.org/tcp/60000/p2p/16Uiu2HAm"],"store_node":"/dns4/chat.example.org/tcp/60000/p2p/16Uiu2HAm","directory":"http://chat.example.org:8080/TOKEN"}"#
    );
    assert_eq!(
        invitation(Given {
            node_port: Some(61000),
            directory_port: Some(61001),
            ..first("Müller", "192.0.2.7")
        }),
        r#"{"phi_chat_network":1,"id":"ID","name":"Müller","cluster_id":CLUSTER,"shards":8,"entry_nodes":["/ip4/192.0.2.7/tcp/61000/p2p/16Uiu2HAm"],"store_node":"/ip4/192.0.2.7/tcp/61000/p2p/16Uiu2HAm","directory":"http://192.0.2.7:61001/TOKEN"}"#
    );
    assert_eq!(
        invitation(Given {
            address: Some("2001:db8::7".to_owned()),
            ..Given::default()
        }),
        r#"{"phi_chat_network":1,"id":"ID","name":"Müller","cluster_id":CLUSTER,"shards":8,"entry_nodes":["/ip6/2001:db8::7/tcp/61000/p2p/16Uiu2HAm"],"store_node":"/ip6/2001:db8::7/tcp/61000/p2p/16Uiu2HAm","directory":"http://[2001:db8::7]:61001/TOKEN"}"#
    );
}

#[test]
fn the_directory_can_be_at_a_url_of_its_own() {
    let folder = TempDir::new().unwrap();
    let directory = |url: Option<&str>| {
        let given = Given {
            directory_url: url.map(str::to_owned),
            ..first("Family", "chat.example.org")
        };
        let network = start(folder.path(), given).unwrap();
        let invitation = network.invitation(PEER_ID).unwrap();
        let invitation: serde_json::Value = serde_json::from_str(&invitation).unwrap();
        let directory = invitation["directory"].as_str().unwrap().to_owned();
        directory.replace(&network.directory_token, "TOKEN")
    };
    let proxied = "https://chat.example.org/TOKEN";
    assert_eq!(directory(Some("https://chat.example.org/")), proxied);
    assert_eq!(directory(None), proxied, "kept");
    assert_eq!(directory(Some("")), "http://chat.example.org:8080/TOKEN");
}

#[test]
fn a_wrong_setting_is_refused_and_changes_nothing() {
    let folder = TempDir::new().unwrap();
    let made = start(folder.path(), first("Family", "chat.example.org")).unwrap();
    let name = |name: &str| Given {
        name: Some(name.to_owned()),
        ..Given::default()
    };
    let address = |address: &str| Given {
        address: Some(address.to_owned()),
        ..Given::default()
    };
    let url = |url: &str| Given {
        directory_url: Some(url.to_owned()),
        ..Given::default()
    };
    let same_ports = Given {
        node_port: Some(8080),
        ..Given::default()
    };
    for given in [
        name(""),
        name("  "),
        name(&"é".repeat(65)),
        name("a\nb"),
        name("a\u{202e}b"),
        name("a\u{2066}b"),
        address(""),
        address("chat.example.org:8080"),
        address("http://chat.example.org"),
        address("chat example.org"),
        address("chat..org"),
        address("-chat.org"),
        address("192.168.1"),
        address("0.0.0.0"),
        address("::"),
        address("a.org/tcp/1"),
        url("chat.example.org"),
        url("https://"),
        url("https://chat.example.org/?a"),
        url("https://chat .example.org"),
        url("ftp://chat.example.org"),
        same_ports,
    ] {
        let what = format!("{given:?}");
        assert!(refused(folder.path(), given), "{what}");
    }
    let kept = start(folder.path(), Given::default()).unwrap();
    assert_eq!(identity(&kept), identity(&made));

    let longest = "é".repeat(64);
    assert_eq!(start(folder.path(), name(&longest)).unwrap().name, longest);
}

#[test]
fn only_the_owner_can_read_what_is_kept() {
    let folder = TempDir::new().unwrap();
    fs::set_permissions(folder.path(), PermissionsExt::from_mode(0o755)).unwrap();
    start(folder.path(), first("Family", "chat.example.org")).unwrap();
    let mode = |path: &Path| fs::metadata(path).unwrap().permissions().mode() & 0o777;
    assert_eq!(mode(folder.path()), 0o700);
    assert_eq!(mode(&folder.path().join("network.json")), 0o600);
}

#[test]
fn a_damaged_file_is_not_replaced_by_a_new_network() {
    let folder = TempDir::new().unwrap();
    start(folder.path(), first("Family", "chat.example.org")).unwrap();
    let file = folder.path().join("network.json");
    fs::write(&file, "{\"id\":").unwrap();
    assert!(refused(folder.path(), first("Family", "chat.example.org")));
    assert_eq!(fs::read_to_string(&file).unwrap(), "{\"id\":");
}

#[test]
fn a_folder_that_others_use_is_left_alone() {
    let folder = TempDir::new().unwrap();
    fs::set_permissions(folder.path(), PermissionsExt::from_mode(0o755)).unwrap();
    fs::write(folder.path().join("letter.txt"), "").unwrap();
    assert!(refused(folder.path(), first("Family", "chat.example.org")));
    let mode = fs::metadata(folder.path()).unwrap().permissions().mode();
    assert_eq!(mode & 0o777, 0o755);
}

#[test]
fn one_server_at_a_time_uses_a_folder() {
    let folder = TempDir::new().unwrap();
    let running = DataDir::open(folder.path()).unwrap();
    assert!(DataDir::open(folder.path()).is_err());
    drop(running);
    assert!(DataDir::open(folder.path()).is_ok());
}
