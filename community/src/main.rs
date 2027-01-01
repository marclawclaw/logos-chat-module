use std::env;
use std::io::{self, Write};
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use phi_community_server::data_dir::{self, DataDir};
use phi_community_server::directory::Directory;
use phi_community_server::network::{Given, Network};
use phi_community_server::node::Node;
use phi_community_server::{Result, http};

const USAGE: &str = "\
Runs a chat network of its own: a message node, the contact directory, and an
invitation that members load in the chat app.

Usage: phi-community-server --name NAME --address HOST [OPTIONS]

  --name NAME            What members see the network called
  --address HOST         Where they reach this machine: a host name or an IP address
  --node-port PORT       TCP port for messages [60000]
  --directory-port PORT  TCP port for the contact directory [8080]
  --directory-url URL    Where they reach the directory instead, if it is behind
                         a proxy. Empty to go back
  --data DIR             Folder for everything the server keeps
                         [$STATE_DIRECTORY, else ./phi-community]
  --help                 Show this

All but --data are saved, so a later start needs none of them.";

const NODE_START_TIME: Duration = Duration::from_secs(60);

static STOP: AtomicBool = AtomicBool::new(false);

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("phi-community-server: {e}");
            ExitCode::FAILURE
        }
    }
}

fn run() -> Result<()> {
    let Some((data, given)) = arguments(env::args().skip(1))? else {
        println!("{USAGE}");
        return Ok(());
    };
    stop_on_signals();

    let data = DataDir::open(&data)?;
    let network = Network::open(&data, given)?;
    let directory = Directory::open(&data.path().join("directory"), &network.directory_token)?;
    let port = network.directory_port;
    let listener = http::listen(port)
        .map_err(|e| format!("can't use TCP port {port} for the contact directory: {e}"))?;

    let mut node = Node::start(&network, &data)?;
    let started = Instant::now();
    let peer_id = watch(&mut node, |node| match node.peer_id() {
        None if started.elapsed() > NODE_START_TIME => {
            Err("the message node doesn't answer".into())
        }
        peer_id => Ok(peer_id),
    })?;
    let Some(peer_id) = peer_id else {
        return Ok(());
    };

    thread::spawn(move || http::serve(listener, move |request| directory.answer(request)));

    let invitation = data.path().join("invitation.json");
    data_dir::write(
        &invitation,
        (network.invitation(&peer_id)? + "\n").as_bytes(),
    )
    .map_err(|e| format!("can't write {}: {e}", invitation.display()))?;
    let instructions = instructions(&network, &invitation.display().to_string());
    // `println` would end the server when nobody reads its output any more.
    let _ = writeln!(io::stdout(), "{instructions}");

    watch(&mut node, |_| Ok(None::<()>))?;
    Ok(())
}

/// Looks for something until it is found, or until this process is asked to
/// stop. Fails once the node has ended, as nothing works without it.
fn watch<T>(
    node: &mut Node,
    mut look: impl FnMut(&Node) -> Result<Option<T>>,
) -> Result<Option<T>> {
    while !STOP.load(Ordering::Relaxed) {
        if let Some(status) = node.ended()? {
            return Err(format!("the message node ended ({status})").into());
        }
        if let Some(found) = look(node)? {
            return Ok(Some(found));
        }
        thread::sleep(Duration::from_millis(200));
    }
    Ok(None)
}

fn instructions(network: &Network, invitation: &str) -> String {
    let Network {
        name,
        node_port,
        directory_port,
        ..
    } = network;
    let ports = match network.directory_url {
        None => format!(
            "Two TCP ports of this machine have to be open to members: {node_port} for messages \
             and {directory_port} for the contact directory."
        ),
        Some(_) => format!(
            "TCP port {node_port} of this machine has to be open to members, for messages. Your \
             proxy has to pass the directory's URL on to TCP port {directory_port}."
        ),
    };
    format!(
        "The network \"{name}\" is running.\n\n\
         The invitation is {invitation}\n\
         Send this file to everyone who should join, and they load it in the chat app. Whoever \
         has it can join, so send it in a way that nobody else can read.\n\n\
         {ports}"
    )
}

/// The folder for the data and the settings, or `None` if asked for help.
fn arguments(mut args: impl Iterator<Item = String>) -> Result<Option<(PathBuf, Given)>> {
    let mut data = env::var("STATE_DIRECTORY").unwrap_or_else(|_| "phi-community".to_owned());
    let mut given = Given::default();
    while let Some(arg) = args.next() {
        let (option, value) = match arg.split_once('=') {
            Some((option, value)) => (option, Some(value.to_owned())),
            None => (arg.as_str(), None),
        };
        let mut value = || {
            let value = value.clone().or_else(|| args.next());
            value.ok_or_else(|| format!("{option} needs a value"))
        };
        match option {
            "--help" | "-h" => return Ok(None),
            "--data" => data = value()?,
            "--name" => given.name = Some(value()?),
            "--address" => given.address = Some(value()?),
            "--node-port" => given.node_port = Some(port(option, &value()?)?),
            "--directory-port" => given.directory_port = Some(port(option, &value()?)?),
            "--directory-url" => given.directory_url = Some(value()?),
            _ => return Err(format!("there is no option {option}, see --help").into()),
        }
    }
    Ok(Some((data.into(), given)))
}

fn port(option: &str, text: &str) -> Result<u16> {
    match text.parse() {
        Ok(port) if port > 0 => Ok(port),
        _ => Err(format!("{option} takes a number from 1 to 65535").into()),
    }
}

fn stop_on_signals() {
    extern "C" fn stop(_: libc::c_int) {
        STOP.store(true, Ordering::Relaxed);
    }
    for signal in [libc::SIGTERM, libc::SIGINT] {
        // SAFETY: the handler only stores to an atomic, which is async-signal-safe.
        unsafe { libc::signal(signal, stop as *const () as libc::sighandler_t) };
    }
}
