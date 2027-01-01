//! The message node, `logosdeliverynode`, as a child of this process: it passes
//! the members' messages on and keeps them for those who are away.

use std::io::{self, Read, Write};
use std::net::{Ipv4Addr, TcpListener, TcpStream};
use std::os::unix::process::CommandExt;
use std::process::{Child, Command, ExitStatus, Stdio};
use std::thread;
use std::time::{Duration, Instant};

use serde_json::Value;

use crate::Result;
use crate::data_dir::{self, DataDir};
use crate::network::{Network, SHARDS};

const PROGRAM: &str = "logosdeliverynode";

/// Chat apps ask for what they missed in the last 30 days.
const KEEP_MESSAGES_SECONDS: u32 = 30 * 24 * 60 * 60;

/// How long the node has to end before it is killed.
const STOP_TIME: Duration = Duration::from_secs(10);

/// Stops the node when dropped.
pub struct Node {
    child: Child,
    /// Where its REST service listens, on this machine only.
    rest_port: u16,
}

impl Node {
    pub fn start(network: &Network, data: &DataDir) -> Result<Self> {
        // The key is in a file because every user of this machine can read the
        // command line.
        let config = data.path().join("node.toml");
        data_dir::write(
            &config,
            format!("nodekey = \"{}\"\n", network.node_key).as_bytes(),
        )
        .map_err(|e| format!("can't write {}: {e}", config.display()))?;

        let rest_port = free_port(network.node_port)?;
        let mut command = Command::new(PROGRAM);
        command
            .current_dir(data.path())
            .stdin(Stdio::null())
            .args([
                "--config-file=node.toml",
                "--relay=true",
                "--store=true",
                "--store-message-db-url=sqlite://messages.sqlite3",
                "--local-storage-path=node",
                "--filter=false",
                "--lightpush=false",
                "--peer-exchange=false",
                "--rendezvous=false",
                "--discv5-discovery=false",
                "--nat=none",
                // Would need a UDP port open too.
                "--quic-support=false",
                // The people of a household or an office share one address.
                "--ip-colocation-limit=0",
                // By default it starts to turn members away at 50.
                "--max-connections=500",
                "--relay-service-ratio=90:10",
                "--rest=true",
                "--rest-address=127.0.0.1",
                // What went wrong, and nothing about the members.
                "--log-level=ERROR",
            ])
            .arg(format!("--cluster-id={}", network.cluster_id))
            .arg(format!("--num-shards-in-network={SHARDS}"))
            .arg(format!(
                "--store-message-retention-policy=time:{KEEP_MESSAGES_SECONDS}"
            ))
            .arg(format!("--tcp-port={}", network.node_port))
            .arg(format!("--listen-address={}", network.listen_address()))
            // Without it the node tells members only the address this machine
            // has on its own network, which may not reach it from elsewhere.
            .arg(format!("--ext-multiaddr={}", network.node_address()))
            .arg(format!("--rest-port={rest_port}"));
        die_with_parent(&mut command);

        let child = command
            .spawn()
            .map_err(|e| format!("can't start {PROGRAM}: {e}"))?;
        Ok(Self { child, rest_port })
    }

    /// How the node ended, if it did.
    pub fn ended(&mut self) -> io::Result<Option<ExitStatus>> {
        self.child.try_wait()
    }

    /// The name its key gives the node on the network. It has one once it
    /// takes connections.
    pub fn peer_id(&self) -> Option<String> {
        let info = self.info().ok()?;
        let address = info["listenAddresses"][0].as_str()?;
        Some(address.rsplit_once("/p2p/")?.1.to_owned())
    }

    fn info(&self) -> io::Result<Value> {
        let mut rest = TcpStream::connect((Ipv4Addr::LOCALHOST, self.rest_port))?;
        rest.set_read_timeout(Some(Duration::from_secs(5)))?;
        rest.write_all(b"GET /info HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n")?;
        let mut answer = String::new();
        rest.read_to_string(&mut answer)?;
        let (_, body) = answer.split_once("\r\n\r\n").unwrap_or_default();
        Ok(serde_json::from_str(body)?)
    }
}

impl Drop for Node {
    fn drop(&mut self) {
        if let Ok(None) = self.child.try_wait() {
            // SAFETY: it only sends a signal, and the id is still the child's,
            // which was not waited for.
            unsafe { libc::kill(self.child.id() as libc::pid_t, libc::SIGTERM) };
        }
        let asked = Instant::now();
        while let Ok(None) = self.child.try_wait() {
            if asked.elapsed() > STOP_TIME {
                let _ = self.child.kill();
                let _ = self.child.wait();
                return;
            }
            thread::sleep(Duration::from_millis(50));
        }
    }
}

/// Has the system kill the child when this process ends without stopping it,
/// as when it is killed itself.
fn die_with_parent(command: &mut Command) {
    let parent = std::process::id();
    // SAFETY: between fork and exec, both calls are async-signal-safe, and
    // making an error from a number allocates nothing.
    unsafe {
        command.pre_exec(move || {
            if libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGKILL) != 0 {
                return Err(io::Error::last_os_error());
            }
            // The parent may have ended before the call.
            if libc::getppid() as u32 != parent {
                return Err(io::Error::from_raw_os_error(libc::ESRCH));
            }
            Ok(())
        });
    }
}

/// A port for the REST service. Fails if `node_port` is taken, which the node
/// itself would say less clearly.
fn free_port(node_port: u16) -> Result<u16> {
    let _node = TcpListener::bind((Ipv4Addr::UNSPECIFIED, node_port))
        .map_err(|e| format!("can't use TCP port {node_port} for messages: {e}"))?;
    let rest = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    Ok(rest.local_addr()?.port())
}
