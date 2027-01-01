#!/usr/bin/env python3
"""Checks that this fork and Logos' released chat_module understand each other.

  tests/interop/run.py [check...]     all checks, if none is named: direct typed group-ours group-made-here group-made-there

Two people run this fork and one runs Logos' release, each in a logosctl daemon of their own, on a network that only
they are in: one delivery node, and a stand-in for the contact registry. Needs Linux, Nix with flakes, and Python 3.
A group takes about two minutes to let somebody in, and the checks for groups run side by side.

Groups with the release are known not to work (KNOWN). It fails if a check has another outcome than expected, also if one
of those starts to work: then take it out of KNOWN and out of the README's table.
"""
import base64, concurrent.futures, json, os, shutil, socket, subprocess, sys, tempfile, threading, time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
RELEASE = "github:logos-co/logos-chat-module/164f51092824ae5a3b06a6496b199cbeae7a13d1"  # v0.4.1
LOGOSCTL = "github:logos-co/logos-logoscore-cli/fab1aa761b2f3ac728d487a7c9c35a28fb8ab3b9"  # 0.4.0
NEEDED = ("delivery_module", "rln_module", "rln_lez_module", "membership_allocation_client_module")
# The boot node of doctests/fleet: a key for tests that is public, and the id that follows from it.
BOOT_KEY, BOOT_ID = "3e6fd28987c2b18facafd2a81b973d4834c3313c93dcd1c02463ce349d8f843f", "16Uiu2HAmFpYD9dAW3AUx2ym8SxUgyQfERRGw2tVv7YDqKR5o9D9K"
OURS, THEIRS = "phi_chat_module", "chat_module"
# GroupV3 changed in libchat after the release (logos-messaging/logos-chat #383, #386 and #419).
KNOWN = ("group-made-here", "group-made-there")


class Failed(Exception):
    pass


def built(ref):
    return subprocess.run(["nix", "build", "--accept-flake-config", "--no-link", "--print-out-paths", ref],
                          check=True, stdout=subprocess.PIPE, text=True).stdout.split()[0]


def until(what, seconds, test):
    end = time.time() + seconds
    while not (got := test()):
        if time.time() > end:
            raise Failed(f"after {seconds} s: {what}")
        time.sleep(1)
    return got


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def registry():
    """What the contact registry does: keeps what accounts publish. The clients check the signatures."""
    held = {}

    class Handler(BaseHTTPRequestHandler):
        def answer(self, code, body=b""):
            self.send_response(code)
            self.send_header("content-length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self):
            self.answer(200, held[self.path]) if self.path in held else self.answer(404)

        def do_POST(self):
            body = self.rfile.read(int(self.headers["content-length"]))
            held[self.path + ("/" + json.loads(body)["device_id"] if self.path == "/v0/keypackage" else "")] = body
            self.answer(200)

        def log_message(self, *_):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return f"http://127.0.0.1:{server.server_port}"


class Daemon:
    def __init__(self, logosctl, root, name, module, packages, env):
        self.logosctl, self.home, self.name, self.module = logosctl, root / name, name, module
        self.home.mkdir()
        self.env = os.environ | env | {"HOME": str(self.home)}
        self.ctl("daemon", "start", "--detach")
        for package in packages:
            self.ctl("install", str(package), "-y")
        self.ctl("module", "load", module)

    def ctl(self, *args):
        done = subprocess.run([self.logosctl, "--json", "--config-dir", f"{self.home}/logos", *args], cwd=self.home, env=self.env,
                              stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=90)
        if done.returncode:
            raise Failed(f"{self.name}: {args[:4]}: {done.stdout[-400:]} {done.stderr[-400:]}")
        return done.stdout

    def call(self, method, *args):
        reply = json.loads(self.ctl("call", self.module, method, *args)).get("result")
        try:
            reply = json.loads(reply) if isinstance(reply, str) else reply
        except ValueError:
            pass
        if isinstance(reply, dict) and "success" in reply:
            if not reply["success"]:
                raise Failed(f"{self.name}: {method}: {reply.get('error')}")
            return reply["value"]
        return reply


class Person(Daemon):
    def online(self):
        self.call("init", 'json:{"delivery_preset":"logos.dev"}')
        until(f"{self.name} is not online", 90, lambda: self.call("status")["delivery_state"] == "online")
        self.address = self.call("get_address")
        return self

    def knows(self, chat):
        return any(c["convo_id"] == chat and not c["history_only"] for c in self.call("list_conversations"))

    def texts(self, chat):
        return [m["content"] for m in self.call("get_messages", chat) if not m["from_self"]]

    def says(self, chat, text, *others, seconds=60):
        self.call("send_message", chat, text)
        for other in others:
            until(f"{other.name} didn't get {text!r}", seconds, lambda: text in other.texts(chat))
            if other.texts(chat).count(text) != 1:
                raise Failed(f"{other.name} got {text!r} twice")


def direct(one, other):
    chat = one.call("create_conversation", other.address)
    until(f"{other.name} is not in the chat", 60, lambda: other.knows(chat))
    time.sleep(3)
    one.says(chat, f"hello from {one.name}", other)
    other.says(chat, f"hello from {other.name}", one)
    return chat


def check_direct(ana, ben, lou):
    direct(ana, lou)
    direct(lou, ben)
    return "text goes both ways, whoever starts the chat"


def check_typed(ana, ben, lou):
    sent = {"content_type": "image/webp", "payload_base64": base64.b64encode(bytes(range(256)) * 4).decode(), "fallback": "sent an image"}
    chat = direct(ana, ben)
    name = ana.call("send_typed_message", chat, "json:" + json.dumps(sent))
    got, = until("ben didn't get the typed message", 60, lambda: ben.call("get_typed_messages", chat, "0"))
    for field, value in (sent | {"message_id": name, "sender": ana.address, "from_self": False}).items():
        if got[field] != value:
            raise Failed(f"{field} is {got[field]!r}, not {value!r}")
    if len(ben.call("get_messages", chat)) != 2:
        raise Failed("the typed message is among ben's text")
    chat = direct(ana, lou)
    ana.call("send_typed_message", chat, "json:" + json.dumps(sent))
    shown = until("lou has nothing of it", 60, lambda: lou.texts(chat)[1:])
    ana.says(chat, "and text after it", lou)
    return f"arrives whole between two of ours. Logos' release shows {len(shown)} line for it: {shown[0][:60]!r}…"


def group(maker, guest, name):
    chat = maker.call("create_group_conversation", name, "")
    maker.call("add_group_members", chat, "json:" + json.dumps([guest.address]))
    until(f"{guest.name} is not in the group", 240, lambda: guest.knows(chat))
    time.sleep(5)
    bad = []
    for who, other in ((maker, guest), (guest, maker)):
        try:
            who.says(chat, f"hello group from {who.name}", other)
        except Failed as e:
            bad.append(str(e))
    if bad:
        raise Failed("the guest joined, but " + "; ".join(bad))
    return "the guest joins, and text goes both ways"


CHECKS = {
    "direct": check_direct,
    "typed": check_typed,
    "group-ours": lambda ana, ben, lou: group(ana, ben, "ours"),
    "group-made-here": lambda ana, ben, lou: group(ana, lou, "made here"),
    "group-made-there": lambda ana, ben, lou: group(lou, ben, "made there"),
}


def main(names):
    names = names or list(CHECKS)
    logosctl = built(f"{LOGOSCTL}#ctl") + "/bin/logosctl"
    here = os.environ.get("OURS", f"git+file://{REPO}")
    package = lambda ref: next(Path(built(ref)).glob("*.lgx"))
    needed = [package(f"{here}#{name}-lgx") for name in NEEDED]
    chat = {OURS: package(f"{here}#lgx"), THEIRS: package(f"{RELEASE}#lgx")}
    root, daemons, bad = Path(tempfile.mkdtemp(prefix="chat-interop-", dir="/tmp")), [], []
    try:
        port = free_port()
        node = f"/ip4/127.0.0.1/tcp/{port}/p2p/{BOOT_ID}"
        common = {"logLevel": "ERROR", "clusterId": 198, "numShardsInCluster": 8, "discv5Discovery": False, "nat": "none"}
        config = lambda **more: json.dumps({"mode": "Core", "messagingOverrides": common | more})
        (root / "delivery.json").write_text(config(entryNodes=[node], storenode=node))
        boot = Daemon(logosctl, root, "boot", "delivery_module", needed, {})
        daemons.append(boot)
        boot.call("createNode", config(nodekey=BOOT_KEY, store=True, **{"tcp-port": port}))
        boot.call("start")
        env = {"LOGOS_CHAT_DELIVERY_CONFIG_PATH": f"{root}/delivery.json", "LOGOS_CHAT_CONTACT_REGISTRY_URL": registry()}
        people = []
        for name, module in (("ana", OURS), ("ben", OURS), ("lou", THEIRS)):
            people.append(Person(logosctl, root, name, module, [*needed, chat[module]], env))
            daemons.append(people[-1])
            people[-1].online()
        print("ana and ben run this fork, lou Logos' release 0.4.1", flush=True)
        with concurrent.futures.ThreadPoolExecutor() as pool:
            running = {pool.submit(CHECKS[name], *people): name for name in names}
            for done in concurrent.futures.as_completed(running):
                name = running[done]
                try:
                    found, works = done.result(), True
                except Failed as e:
                    found, works = e, False
                if works == (name in KNOWN):
                    bad.append(name)
                says = ("WORKS NOW" if name in KNOWN else "ok") if works else ("known" if name in KNOWN else "FAIL")
                print(f"{says:<6}{name}: {found}", flush=True)
    finally:
        for daemon in daemons:
            subprocess.run([logosctl, "--config-dir", f"{daemon.home}/logos", "daemon", "stop"], env=daemon.env, capture_output=True)
        if os.environ.get("KEEP"):
            print("kept", root)
        else:
            shutil.rmtree(root, ignore_errors=True)
    return 1 if bad else 0


if __name__ == "__main__":
    if set(sys.argv[1:]) - set(CHECKS):
        sys.exit(__doc__)
    sys.exit(main(sys.argv[1:]))
