#!/usr/bin/env python3
"""Two people chat over a delivery network that runs on this machine, sending only through its mix
network. Shows that their messages arrive, that each one left through the mix, and that with the
mix nodes stopped a message stays unsent and is reported, although an open send would arrive.

Needs LOGOSCTL, the program, and these packages: CHAT (`nix build .#lgx`), DELIVERY, RLN, RLN_LEZ
and ALLOCATION (.#delivery_module-lgx, .#rln_module-lgx, .#rln_lez_module-lgx and
.#membership_allocation_client_module-lgx). GROUP=1 adds a group, which takes about three minutes
more. RUNS is how many messages to time, 10 unless set. KEEP=1 leaves the files behind. Nothing
leaves the machine: it runs its own contact registry too.
"""

import base64
import contextlib
import glob
import http.server
import itertools
import json
import os
import re
import shutil
import signal
import socket
import statistics
import subprocess
import sys
import tempfile
import threading
import time

HERE = os.path.dirname(os.path.abspath(__file__))
MODULES = ["DELIVERY", "RLN", "RLN_LEZ", "ALLOCATION", "CHAT"]
MIX_NODES = 5  # Delivery wants 4 it can use, and a path takes 3.
RUNS = int(os.environ.get("RUNS", "10"))
MIX_LIMIT = 16 * 1024  # The largest text at "required".


def check(condition, what):
    if not condition:
        raise AssertionError(what)
    print(f"   ok: {what}", flush=True)


def until(seconds, what, answer):
    """The first true thing `answer` returns."""
    end = time.monotonic() + seconds
    while not (found := answer()):
        if time.monotonic() > end:
            raise AssertionError(f"never, in {seconds} s: {what}")
        time.sleep(0.2)
    return found


def package(module):
    """The package file, which a `nix build` result holds."""
    path = os.environ[module]
    return glob.glob(f"{path}/*.lgx")[0] if os.path.isdir(path) else path


def free_endpoint(last=itertools.count(2)):
    """A loopback address of its own, since a node keeps few peers at one address, and a port."""
    address = f"127.0.0.{next(last)}"
    with socket.socket() as s:
        s.bind((address, 0))
        return address, s.getsockname()[1]


def listening(endpoint):
    address, port = endpoint
    return {"listenIpv4": address, "nat": f"extip:{address}", "p2pTcpPort": port}


def read(path):
    with contextlib.suppress(FileNotFoundError), open(path, errors="replace") as file:
        return file.read()
    return ""


class Registry(http.server.BaseHTTPRequestHandler):
    """The contact registry's four calls. It checks nothing, as its readers do."""

    kept = {}

    def log_message(self, *_):
        pass

    def answer(self, code, body=b""):
        self.send_response(code)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        body = self.kept.get(self.path)
        self.answer(404 if body is None else 200, body or b"")

    def do_POST(self):
        body = self.rfile.read(int(self.headers["Content-Length"]))
        path = self.path
        if path == "/v0/keypackage":
            path += "/" + json.loads(body)["device_id"]
        self.kept[path] = body
        self.answer(200)


class Node:
    """A delivery node that isn't anyone's, in its own process (node.py)."""

    def __init__(self, root, name, library, peers, **overrides):
        self.name, endpoint = name, free_endpoint()
        self.log = f"{root}/{name}.log"
        config = {"mode": "Core", "messagingOverrides": {
            **LOCAL_NETWORK, **listening(endpoint), "entryNodes": peers, "logOutput": self.log,
            "localStoragePath": f"{root}/{name}", **overrides}}
        self.process = subprocess.Popen(
            [sys.executable, f"{HERE}/node.py", library, json.dumps(config)], cwd=root,  # Where it stores messages.
            stdin=subprocess.PIPE, stdout=subprocess.PIPE,
            stderr=open(f"{root}/{name}.err", "w"), text=True)
        about = self.answer()
        self.address = "/ip4/{}/tcp/{}/p2p/{}".format(*endpoint, about["peer_id"])
        self.mix_key = about["mix_key"].removeprefix("0x")

    def answer(self):
        """The next line of JSON it prints, past what the library logs there as it starts."""
        for line in self.process.stdout:
            if line[0] in '{"':
                return json.loads(line)
        raise AssertionError(f"a node stopped, see {self.log} and its .err")

    def metric(self, name):
        self.process.stdin.write("\n")
        self.process.stdin.flush()
        text = self.answer()
        return sum(float(v) for v in re.findall(rf"^{re.escape(name)} (\S+)", text, re.M))

    def stop(self):
        self.process.kill()
        self.process.wait()


LOCAL_NETWORK = {
    "clusterId": 198, "numShardsInCluster": 8, "discv5Discovery": False, "quicSupport": False,
    "logLevel": "DEBUG", "mixAllowAllAddresses": True}


class User:
    """A Logos daemon of its own, with phi_chat_module."""

    def __init__(self, root, name, nodes, level, asked):
        self.name, self.root = name, f"{root}/{name}"
        os.makedirs(f"{self.root}/home")
        self.log = f"{self.root}/delivery.log"
        mix = [n for n in nodes if n.mix_key]
        overrides = {
            **LOCAL_NETWORK, "logOutput": self.log, "entryNodes": [n.address for n in nodes],
            "mixNodes": [f"{n.address}:{n.mix_key}" for n in mix], "storenode": nodes[0].address,
            **listening(free_endpoint())}
        if level:
            overrides["anonymityLevel"] = level
        with open(f"{self.root}/delivery.json", "w") as file:
            json.dump({"mode": "Core", "messagingOverrides": overrides}, file)
        self.env = {**os.environ, "HOME": f"{self.root}/home",
                    "LOGOS_CHAT_DELIVERY_CONFIG_PATH": f"{self.root}/delivery.json",
                    "LOGOS_CHAT_CONTACT_REGISTRY_URL": REGISTRY_URL}
        self.daemon = self.start("daemon", "daemon", "start")
        until(60, f"{name}'s daemon", lambda: self.ctl("status", check=False).returncode == 0)
        for module in MODULES:
            self.ctl("install", package(module), "-y")
        self.ctl("module", "load", "phi_chat_module")
        self.watch = self.start("events", "watch", "phi_chat_module")
        time.sleep(1)
        self.init = self.call("init", "json:" + json.dumps(
            {"log_level": "debug", **({"anonymity": asked} if asked else {})}))

    def command(self, *args):
        return [os.environ["LOGOSCTL"], "--json", "--config-dir", f"{self.root}/logos", *args]

    def start(self, output, *args):
        file = open(f"{self.root}/{output}.log", "w")
        return subprocess.Popen(self.command(*args), env=self.env, stdout=file, stderr=file,
                                start_new_session=True)

    def ctl(self, *args, check=True):
        done = subprocess.run(self.command(*args), env=self.env, capture_output=True, text=True,
                              timeout=180)
        if check and done.returncode:
            raise AssertionError(f"{self.name}: {args[:3]}: {done.stdout}{done.stderr}"[:900])
        return done

    def call(self, method, *args):
        return json.loads(self.ctl("call", "phi_chat_module", method, *args).stdout)["result"]

    def ok(self, method, *args):
        answer = self.call(method, *args)
        if not answer["success"]:
            raise AssertionError(f"{self.name}: {method}: {answer}"[:900])
        return answer["value"]

    def online(self):
        until(90, f"{self.name} online", lambda: self.call("status")["delivery_state"] == "online")

    def messages(self, chat):
        return self.call("get_messages", chat)

    def chats(self):
        return [c["convo_id"] for c in self.call("list_conversations")]

    def reads(self, chat, text, seconds=60):
        return until(seconds, f"{self.name} reads {text[:40]!r}", lambda: next(
            (m for m in self.messages(chat) if m["content"] == text and not m["from_self"]), None))

    def failures(self):
        """Each message_failed event's line."""
        return [line for line in read(f"{self.root}/events.log").splitlines()
                if "message_failed" in line]

    def stop(self):
        for process in (self.watch, self.daemon):
            with contextlib.suppress(ProcessLookupError):
                os.killpg(process.pid, signal.SIGTERM)
        for process in (self.watch, self.daemon):
            try:
                process.wait(20)
            except subprocess.TimeoutExpired:
                os.killpg(process.pid, signal.SIGKILL)


def hashes(log, line):
    """The messages that a node's log has `line` about, in order."""
    return re.findall(rf"{line}.*?msg_?[hH]ash=(0x[0-9a-f]+)", read(log))


def sent_openly(user):
    """What the user's node says of the sends it didn't put through the mix."""
    return [line for line in read(user.log).splitlines()
            if re.search("message delivery via (Relay|Lightpush)|mixify=false", line)]


def check_route(sender, others):
    """What a sender sent reached the network from the last mix node of its path, not from it. A
    user's node is a mix node too, so that can be the receiver's."""
    until(30, f"{sender.name}'s node hears that each message is out", lambda: set(
        hashes(sender.log, "Trying message delivery")) <= set(
        hashes(sender.log, "Message propagated via Mix")))
    sent = hashes(sender.log, "Message propagated via Mix")
    check(sent, f"{sender.name}'s node sent {len(sent)} messages through the mix")
    check(not sent_openly(sender), f"{sender.name}'s node sent nothing openly")
    exits = {h: n.name for n in others for h in hashes(n.log, "Handling lightpush request")}
    check(set(sent) <= set(exits), "another node published each of them, and these did: "
          + ", ".join(sorted({exits.get(h, "?") for h in sent})))
    asked = [line for n in others for line in read(n.log).splitlines()
             if "Handling lightpush request" in line]
    check(all(" peer_id= " in line for line in asked), "and it wasn't told who sent it")


def timed(sender, receiver, chat, their_chat):
    """How long messages took from send_message to message_received, in milliseconds."""
    took = []
    for run in range(RUNS):
        text = f"timed {run}"
        sender.ok("send_message", chat, text)
        got = receiver.reads(their_chat, text)["timestamp_ms"]
        sent = next(m["timestamp_ms"] for m in sender.messages(chat) if m["content"] == text)
        took.append(got - sent)
    print(f"   {len(took)} messages took {statistics.median(took):.0f} ms in the middle, "
          f"{min(took)} to {max(took)} ms", flush=True)


def open_chat(alice, bob):
    chat = alice.ok("create_conversation", bob.call("get_address"))
    alice.ok("send_message", chat, "hello bob")
    theirs = until(60, "bob has the chat", bob.chats)[0]
    bob.reads(theirs, "hello bob")
    bob.ok("send_message", theirs, "hello alice")
    alice.reads(chat, "hello alice")
    return chat, theirs


def group_chat(alice, bob):
    group = alice.ok("create_group_conversation", "Mixed", "")
    alice.ok("add_group_members", group, "json:" + json.dumps([bob.call("get_address")]))
    until(300, "bob joins the group", lambda: group in bob.chats())
    for sender, receiver, text in (alice, bob, "hello group"), (bob, alice, "hello back"):
        sender.ok("send_message", group, text)
        receiver.reads(group, text, 90)
    check(True, "a group works through the mix")


def scenario(root, library, level, asked, body):
    """Runs `body` with a fresh network and alice and bob on it."""
    os.makedirs(root)
    running = []
    try:
        # A node without mix that stays up, so that alice and bob always have a way to each other.
        nodes = [Node(root, "plain", library, [], store=True)]
        nodes[0].mix_key = ""
        running += nodes
        for i in range(1, MIX_NODES + 1):
            nodes.append(Node(root, f"mix{i}", library, [n.address for n in nodes], mix=True))
            running.append(nodes[-1])
        users = []
        for name in "alice", "bob":
            users.append(User(root, name, nodes, level, asked))
            running.append(users[-1])
        for user in users:
            if not user.init["success"]:
                raise AssertionError(f"{user.name}: init: {user.init}")
        body(nodes, *users)
    finally:
        for one in reversed(running):
            one.stop()


def stop_mix(nodes):
    for node in nodes:
        if node.mix_key:
            node.stop()


def required(nodes, alice, bob):
    for user in alice, bob:
        user.online()
        status = user.call("status")
        check(status["anonymity"] == "required", f"{user.name}'s status says required")
    chat, theirs = open_chat(alice, bob)
    check(True, "a chat opens and messages arrive both ways")
    long = "long " * 3000
    alice.ok("send_message", chat, long)
    bob.reads(theirs, long)
    check(True, f"a text of {len(long)} bytes arrives, in parts")
    refused = alice.call("send_message", chat, "x" * (MIX_LIMIT + 1))
    check(not refused["success"] and str(MIX_LIMIT) in str(refused),
          f"a larger one is refused: {refused['error']}")
    timed(alice, bob, chat, theirs)
    if os.environ.get("GROUP"):
        group_chat(alice, bob)
    for user, other in (alice, bob), (bob, alice):
        check_route(user, [*nodes, other])
    mix = [n for n in nodes if n.mix_key]
    passed = [int(n.metric('mix_messages_recvd_total{type="Intermediate"}')) for n in mix]
    check(all(passed), f"each mix node passed packets on: {passed}")

    print("-- the mix nodes stop", flush=True)
    stop_mix(nodes)
    sent_before = len(hashes(alice.log, "Message propagated via Mix"))
    alice.ok("send_message", chat, "are you there")
    failed = until(60, "alice is told", alice.failures)
    check(True, f"alice is told that it wasn't sent: {failed[-1][:400]}")
    time.sleep(20)
    check(all(m["content"] != "are you there" for m in bob.messages(theirs)),
          "bob never got it")
    check(len(hashes(alice.log, "Message propagated via Mix")) == sent_before
          and not sent_openly(alice), "alice's node sent nothing")


def off(nodes, alice, bob):
    for user in alice, bob:
        user.online()
        check(user.call("status")["anonymity"] == "off", f"{user.name}'s status says off")
    chat, theirs = open_chat(alice, bob)
    timed(alice, bob, chat, theirs)
    check(sent_openly(alice), "alice's node sends openly")
    stop_mix(nodes)
    alice.ok("send_message", chat, "are you there")
    # Bob's node can need a minute to find a relay peer again, when it was using the mix nodes.
    bob.reads(theirs, "are you there", 180)
    check(True, "with the mix nodes stopped, an open message still arrives")


def refused(nodes, alice, bob):
    status = until(60, "alice's node is refused", lambda: next(
        (s for s in [alice.call("status")] if s["delivery_state"] == "error"), None))
    check(status["anonymity"] != "required", f"status says {status['anonymity']}")
    print(f"   {status['detail']}", flush=True)
    answer = alice.call("create_conversation", bob.call("get_address"))
    check(not answer["success"], f"alice can't open a chat: {answer['error']}")
    check(not sent_openly(alice) and not hashes(alice.log, "Trying message delivery"),
          "alice's node sent nothing")


def main():
    global REGISTRY_URL
    registry = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Registry)
    threading.Thread(target=registry.serve_forever, daemon=True).start()
    REGISTRY_URL = f"http://127.0.0.1:{registry.server_port}"
    root = tempfile.mkdtemp(prefix="chat-mix-")
    try:
        with tempfile.TemporaryDirectory() as unpacked:
            subprocess.run(["tar", "xzf", package("DELIVERY"), "-C", unpacked], check=True)
            found = glob.glob(f"{unpacked}/**/liblogosdelivery.so", recursive=True)[0]
            shutil.copytree(os.path.dirname(found), f"{root}/lib")
        library = f"{root}/lib/liblogosdelivery.so"
        print("-- required", flush=True)
        scenario(f"{root}/required", library, "Required", "required", required)
        print("-- off", flush=True)
        scenario(f"{root}/off", library, "None", "off", off)
        print("-- required, but the node's file doesn't say so", flush=True)
        scenario(f"{root}/refused", library, None, "required", refused)
        print("PASSED")
    finally:
        if os.environ.get("KEEP"):
            print(f"kept {root}")
        else:
            shutil.rmtree(root, ignore_errors=True)


if __name__ == "__main__":
    main()
