//! The program with a real node. Needs `logosdeliverynode` in PATH, so these run
//! only when asked for: `cargo test -- --ignored`.

use std::fs;
use std::io::{BufRead, BufReader};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::Path;
use std::process::{Child, Command, ExitStatus, Stdio};
use std::thread;
use std::time::{Duration, Instant};

use serde_json::Value;
use tempfile::TempDir;

mod common;
use common::{Account, Device, get, post};

struct Server {
    process: Child,
    invitation: Value,
}

impl Server {
    /// Starts it in `folder` and waits until it says that it runs.
    fn start(folder: &Path, settings: &[&str]) -> Self {
        let mut process = Command::new(env!("CARGO_BIN_EXE_phi-community-server"))
            .arg("--data")
            .arg(folder)
            .args(settings)
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let output = BufReader::new(process.stdout.take().unwrap());
        let running = |line: &String| line.contains("is running");
        assert!(output.lines().map_while(Result::ok).any(|l| running(&l)));
        let invitation = fs::read(folder.join("invitation.json")).unwrap();
        Self {
            process,
            invitation: serde_json::from_slice(&invitation).unwrap(),
        }
    }

    /// Where the directory is, and the path of its token.
    fn directory(&self) -> (SocketAddr, String) {
        let url = self.invitation["directory"].as_str().unwrap();
        let (at, token) = url["http://".len()..].split_once('/').unwrap();
        (at.parse().unwrap(), format!("/{token}"))
    }

    fn node(&self) -> u32 {
        let id = self.process.id();
        let children = fs::read_to_string(format!("/proc/{id}/task/{id}/children")).unwrap();
        children.trim().parse().unwrap()
    }

    fn signal(&self, signal: &str) {
        kill(self.process.id(), signal);
    }

    fn ended(&mut self) -> ExitStatus {
        within(Duration::from_secs(15), || self.process.try_wait().unwrap())
    }
}

fn kill(process: u32, signal: &str) {
    let mut kill = Command::new("kill");
    kill.args([signal, &process.to_string()]);
    assert!(kill.status().unwrap().success());
}

fn within<T>(limit: Duration, mut look: impl FnMut() -> Option<T>) -> T {
    let started = Instant::now();
    loop {
        if let Some(found) = look() {
            return found;
        }
        assert!(started.elapsed() < limit, "not within {limit:?}");
        thread::sleep(Duration::from_millis(50));
    }
}

fn is_gone(process: u32) -> Option<()> {
    (!Path::new(&format!("/proc/{process}")).exists()).then_some(())
}

fn free_ports() -> [String; 2] {
    let free = [(); 2].map(|()| TcpListener::bind("127.0.0.1:0").unwrap());
    free.map(|port| port.local_addr().unwrap().port().to_string())
}

#[test]
#[ignore = "needs logosdeliverynode"]
fn a_network_outlives_a_restart() {
    let folder = TempDir::new().unwrap();
    let [node_port, directory_port] = free_ports();
    let mut first = Server::start(
        folder.path(),
        &[
            "--name=Royer family",
            "--address=127.0.0.1",
            "--node-port",
            &node_port,
            "--directory-port",
            &directory_port,
        ],
    );
    let (at, token) = first.directory();
    let node = first.invitation["store_node"].as_str().unwrap();
    assert!(node.starts_with(&format!("/ip4/127.0.0.1/tcp/{node_port}/p2p/16Uiu2")));
    TcpStream::connect(format!("127.0.0.1:{node_port}")).unwrap();

    let (account, device) = (Account::new(), Device::new());
    let log = account.log(&["Raya"]);
    let path = format!("{token}{}", account.path());
    assert_eq!(post(at, &path, &log).status, 200);
    let key_package = device.key_package(1, b"key package").to_string();
    let publish = format!("{token}/v0/keypackage");
    assert_eq!(post(at, &publish, key_package.as_bytes()).status, 200);

    let node = first.node();
    first.signal("-TERM");
    assert!(first.ended().success());
    is_gone(node).expect("the server waits for its node");

    let mut second = Server::start(folder.path(), &[]);
    assert_eq!(second.invitation, first.invitation);
    assert_eq!(get(at, &path).body, log);
    assert_eq!(get(at, &format!("{token}{}", device.path())).status, 200);
    second.signal("-INT");
    assert!(second.ended().success());
}

#[test]
#[ignore = "needs logosdeliverynode"]
fn neither_outlives_the_other() {
    let folder = TempDir::new().unwrap();
    let [node_port, directory_port] = free_ports();
    let ports = [
        format!("--node-port={node_port}"),
        format!("--directory-port={directory_port}"),
    ];
    let settings = ["--name=Family", "--address=127.0.0.1", &ports[0], &ports[1]];

    let mut server = Server::start(folder.path(), &settings);
    kill(server.node(), "-KILL");
    assert!(!server.ended().success());

    let mut server = Server::start(folder.path(), &[]);
    let node = server.node();
    server.signal("-KILL");
    server.ended();
    within(Duration::from_secs(5), || is_gone(node));
}
