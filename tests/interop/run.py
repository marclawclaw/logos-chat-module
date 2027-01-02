#!/usr/bin/env python3
"""Checks that this fork and Logos' released chat_module understand each other.

  tests/interop/run.py [check...]     all checks, if none is named: direct typed status replies changes identities restart group-ours
                                      group-run group-made-here group-made-there killed unconfirmed resend

Four people run this fork and one runs Logos' release, each in a logosctl daemon of their own, on a network that only
they are in: one delivery node, and a stand-in for the contact registry. Needs Linux, Nix with flakes, and Python 3.
A group takes about two minutes for each change, and the checks run side by side, but for the one that takes the
network down. All of them take about 20 minutes, most of it in group-run. In killed, everybody in a group ends again and
again in the middle of things, and in unconfirmed one does right after each message; KILLS=50 makes that 50 times instead of 12.

Groups with the release are known not to work (KNOWN). It fails if a check has another outcome than expected, also if one
of those starts to work: then take it out of KNOWN and out of the README's table.
"""
import base64, concurrent.futures, json, os, random, shutil, signal, socket, subprocess, sys, tempfile, threading, time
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

    def stop(self):
        self.ctl("daemon", "stop")

    def start(self):
        self.ctl("daemon", "start", "--detach")
        self.ctl("module", "load", self.module)

    def kill(self):
        """Ends the daemon and its modules with no chance to finish anything, as when the computer loses power."""
        mine = f"HOME={self.home}".encode()
        for process in Path("/proc").glob("[0-9]*"):
            try:
                if mine in (process / "environ").read_bytes().split(b"\0"):
                    os.kill(int(process.name), signal.SIGKILL)
            except (FileNotFoundError, ProcessLookupError, PermissionError):
                pass

    def ctl(self, *args):
        try:
            done = subprocess.run([self.logosctl, "--json", "--config-dir", f"{self.home}/logos", *args], cwd=self.home, env=self.env,
                                  stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=90)
        except subprocess.TimeoutExpired:
            raise Failed(f"{self.name}: {args[:4]}: no answer after 90 s")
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


class Boot(Daemon):
    def serve(self):
        self.call("createNode", self.config)
        self.call("start")


class Person(Daemon):
    def online(self):
        self.call("init", 'json:{"delivery_preset":"logos.dev"}')
        until(f"{self.name} is not online", 90, lambda: self.call("status")["delivery_state"] == "online")
        self.address = self.call("get_address")
        return self

    def chat(self, chat):
        return next((c for c in self.call("list_conversations") if c["convo_id"] == chat), None)

    def roster(self, chat):
        return {m["address"]: m["role"] for m in self.call("list_group_members", chat) if not m["pending"]}

    def refused(self, reason, method, *args):
        try:
            self.call(method, *args)
        except Failed as e:
            if reason not in str(e):
                raise Failed(f"refused for another reason than {reason!r}: {e}")
        else:
            raise Failed(f"{self.name} could {method}")

    def knows(self, chat):
        return any(c["convo_id"] == chat and not c["history_only"] for c in self.call("list_conversations"))

    def message(self, chat, text):
        return next((m for m in self.call("get_messages", chat) if m["content"] == text), None)

    def status(self, chat, text):
        return self.message(chat, text)["status"]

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


def check_direct(ana, ben, lou, noa):
    direct(ana, lou)
    direct(lou, ben)
    return "text goes both ways, whoever starts the chat"


def check_typed(ana, ben, lou, noa):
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


def check_status(ana, ben, lou, noa):
    chat = direct(ana, ben)
    ana.call("send_message", chat, "delivered?")
    started = time.time()
    # libchat confirms after 30 to 45 quiet seconds, when ben's timer runs out before ana's does.
    until("ben's app didn't confirm the message", 300, lambda: ana.status(chat, "delivered?") == "delivered")
    took = time.time() - started
    if (to := ana.message(chat, "delivered?")["delivered_to"]) != [ben.address]:
        raise Failed(f"delivered to {to}, not ben")
    chat = direct(ana, lou)
    ana.says(chat, "delivered?", lou)
    time.sleep(40)
    if (status := ana.status(chat, "delivered?")) != "sent":
        raise Failed(f"lou said nothing yet, and the message is {status}")
    lou.says(chat, "yes", ana)
    until("lou's answer didn't confirm it", 20, lambda: ana.status(chat, "delivered?") == "delivered")
    return f"delivered {took:.0f} s after it was sent, and to Logos' release once it writes back"


def check_replies(ana, ben, lou, noa):
    chat = direct(ana, ben)
    for one, other in ((ana, ben), (ben, ana)):
        target = one.message(chat, f"hello from {other.name}")["message_id"]
        text = f"{one.name} answers"
        name = one.call("send_reply", chat, text, target)
        got = until(f"{other.name} didn't get the reply", 60, lambda: other.message(chat, text))
        if (got["message_id"], got.get("in_reply_to")) != (name, target):
            raise Failed(f"{other.name} got {got}")
        one.call("set_reaction", chat, target, "\U0001F44D", "true")
        shown = lambda who: [(r["emoji"], r["address"]) for r in who.message(chat, f"hello from {other.name}")["reactions"]]
        until(f"{other.name} didn't get the reaction", 60, lambda: shown(other) == [("\U0001F44D", one.address)])
        one.call("set_reaction", chat, target, "\U0001F44D", "false")
        until(f"{other.name} still has the reaction", 60, lambda: shown(other) == [])
    chat = direct(ana, lou)
    target = ana.message(chat, "hello from lou")["message_id"]
    ana.call("send_reply", chat, "ana answers", target)
    reply = until("lou has nothing of the reply", 60, lambda: lou.texts(chat)[1:])
    ana.call("set_reaction", chat, target, "\U0001F44D", "true")
    reaction = until("lou has nothing of the reaction", 60, lambda: lou.texts(chat)[2:])
    return f"both ways between two of ours. Logos' release shows {reply[0]!r} and {reaction[0]!r}"


def check_changes(ana, ben, lou, noa):
    """Edited, deleted and disappearing messages."""
    def has(who, name, **fields):
        held = [m for m in who.call("get_messages", chat) if m.get("message_id") == name]
        return held and all(held[0].get(field) == value for field, value in fields.items())

    chat = direct(ana, ben)
    for one, other in ((ana, ben), (ben, ana)):
        name = one.message(chat, f"hello from {one.name}")["message_id"]
        one.call("edit_message", chat, name, f"{one.name} was here")
        until(f"{other.name} didn't get the edit", 60, lambda: has(other, name, content=f"{one.name} was here", edited=True))
        one.call("delete_messages", chat, "json:" + json.dumps([name]))
        until(f"{other.name} didn't get the deletion", 60, lambda: has(other, name, content="", deleted=True))
    ana.call("set_disappearing", chat, "5")
    until("ben didn't learn how long messages stay", 60,
          lambda: any(c["convo_id"] == chat and c["disappear_after_s"] == 5 for c in ben.call("list_conversations")))
    ana.says(chat, "psst", ben)
    name = ben.message(chat, "psst")["message_id"]
    until("ana's own message stays", 60, lambda: not has(ana, name))
    if not has(ben, name, disappear_after_s=5):
        raise Failed("ben's copy went before he read it")
    ben.call("mark_read", chat, "json:" + json.dumps([name]))
    until("the message stays with ben", 60, lambda: not has(ben, name))

    chat = direct(ana, lou)
    name = ana.message(chat, "hello from ana")["message_id"]
    ana.call("edit_message", chat, name, "ana was here")
    edit = until("lou has nothing of the edit", 60, lambda: lou.texts(chat)[1:])
    ana.call("delete_messages", chat, "json:" + json.dumps([name]))
    deletion = until("lou has nothing of the deletion", 60, lambda: lou.texts(chat)[2:])
    if "hello from ana" not in lou.texts(chat):
        raise Failed("the release lost the message, so the README is wrong")
    return f"both ways between two of ours. Logos' release keeps the message, and shows {edit[0]!r} and {deletion[0]!r}"


def check_group_run(ana, ben, noa, kim):
    SOON = 420
    names = lambda *people: "json:" + json.dumps([p.address for p in people])
    chat = ana.call("create_group_conversation", "weekend", "")
    ana.call("add_group_members", chat, names(ben, kim))
    for guest in (ben, kim):
        until(f"{guest.name} is not in the group", SOON, lambda: guest.knows(chat))

    def agree(people, admins):
        expected = {p.address: "admin" if p in admins else "member" for p in people}
        for p in people:
            until(f"{p.name} doesn't have the roster: {p.roster(chat)}", SOON, lambda: p.roster(chat) == expected)
            if p.chat(chat)["own_role"] != expected[p.address]:
                raise Failed(f"{p.name} is {p.chat(chat)['own_role']!r} to itself")

    agree((ana, ben, kim), [ana])
    time.sleep(5)
    ana.says(chat, "hello both", ben, kim)
    ben.refused("only an admin", "set_group_metadata", chat, "mine", "")
    ana.call("set_member_role", chat, kim.address, "admin")
    agree((ana, ben, kim), [ana, kim])

    # Asked for right before the end: it waits in the store, and is made after the restart.
    kim.call("set_group_metadata", chat, "sailing", "on Sunday")
    kim.call("set_invite_policy", chat, "admins")
    waiting = [c["change"] for c in kim.call("list_pending_group_changes", chat)]
    if waiting != ["metadata", "invite_policy"]:
        raise Failed(f"kim's changes wait as {waiting}")
    kim.stop()
    kim.start()
    kim.online()
    for p in (ana, ben, kim):
        until(f"{p.name} doesn't have the new name and policy: {p.chat(chat)}", SOON, lambda: (c := p.chat(chat)) and (
            c.get("name"), c.get("description"), c["invite_policy"]) == ("sailing", "on Sunday", "admins"))
    until("kim's changes still wait", 30, lambda: not kim.call("list_pending_group_changes", chat))
    ben.refused("only an admin", "add_group_members", chat, names(noa))
    time.sleep(5)
    kim.says(chat, "hello from kim", ana, ben)

    ana.call("remove_group_members", chat, names(ben))
    agree((ana, kim), [ana, kim])
    until("ben doesn't know that he was removed", SOON, lambda: ben.call("get_conversation_status", chat) == "closed")
    if ben.chat(chat)["left"] or ben.texts(chat) != ["hello both", "hello from kim"]:
        raise Failed(f"ben has {ben.chat(chat)}")
    ben.refused("you were removed", "send_message", chat, "hello?")
    time.sleep(5)
    ana.says(chat, "without ben", kim)

    ana.call("leave_group", chat)
    if not ana.chat(chat)["left"] or ana.call("get_conversation_status", chat) != "closed":
        raise Failed(f"ana left, and has {ana.chat(chat)}")
    ana.refused("you left", "send_message", chat, "one more")
    agree((kim,), [kim])
    kim.refused("remove yourself", "remove_group_members", chat, names(kim))

    kim.call("add_group_members", chat, names(ana))
    until("ana is not back", SOON, lambda: not ana.chat(chat)["left"])
    agree((ana, kim), [kim])
    time.sleep(5)
    kim.says(chat, "welcome back", ana)
    ana.says(chat, "thanks", kim)
    if ana.texts(chat) != ["hello from kim", "welcome back"]:
        raise Failed(f"ana has {ana.texts(chat)}")
    if "without ben" in ben.texts(chat) or "welcome back" in ben.texts(chat):
        raise Failed("ben reads what was sent after he was removed")
    return "roles, a rename that waited through a restart, a policy that holds, a removal, and leaving and coming back"


def check_identities(ana, ben, lou, noa):
    second = ben.call("create_account", "Ben at work", "false")
    temporary = ben.call("create_account", "", "true")
    for account in (second, temporary):
        chat = ana.call("create_conversation", account)
        ana.call("send_message", chat, "for you?")
        handle = f"{account}.{chat}"
        until("the identity didn't get the text", 60, lambda: "for you?" in ben.texts(handle))
        ben.call("send_message", handle, "for me")
        until("ana didn't get the answer", 60, lambda: "for me" in ana.texts(chat))
        if (sender := ana.message(chat, "for me")["sender"]) != account:
            raise Failed(f"the answer came from {sender}")
    chat = lou.call("create_conversation", second)
    lou.call("send_message", chat, "work?")
    until("the release didn't reach the identity", 60, lambda: "work?" in ben.texts(f"{second}.{chat}"))
    within = ben.call("create_conversation", second)
    ben.call("send_message", within, "note to self")
    until("one identity didn't hear the other", 60, lambda: "note to self" in ben.texts(f"{second}.{within}"))
    return "a second and a temporary one each talk as themselves, and to each other"


def check_restart(ana, ben, lou, noa):
    chats = {"direct": (direct(noa, ben), ben), "with the release": (direct(noa, lou), lou)}
    chat = noa.call("create_group_conversation", "ours", "")
    noa.call("add_group_members", chat, "json:" + json.dumps([ben.address]))
    until("ben is not in the group", 240, lambda: ben.knows(chat))
    time.sleep(5)
    noa.says(chat, "hello group", ben)
    ben.says(chat, "hello noa", noa)
    chats["group"] = (chat, ben)
    address = noa.address
    noa.stop()
    for chat, other in chats.values():
        for n in range(3):
            other.call("send_message", chat, f"missed {n}")
    time.sleep(5)
    started = time.time()
    noa.start()
    noa.online()
    if noa.address != address:
        raise Failed("noa came back as another account")
    missed = [f"missed {n}" for n in range(3)]
    for kind, (chat, other) in chats.items():
        until(f"noa didn't get what was sent meanwhile: {kind}: {noa.texts(chat)}", 120, lambda: noa.texts(chat)[-3:] == missed)
        if len(noa.texts(chat)) != 4:
            raise Failed(f"{kind}: noa has {noa.texts(chat)}")
    took = time.time() - started
    for kind, (chat, other) in chats.items():
        if not noa.knows(chat):
            raise Failed(f"{kind} is history only")
        noa.says(chat, "back again", other)
        other.says(chat, "welcome back", noa)
    return f"what was sent meanwhile was there {took:.0f} s after the start, and {', '.join(chats)} go on"


def check_killed(ana, ben, lou, noa):
    people = ana, ben, noa
    chat = ana.call("create_group_conversation", "killed", "")
    ana.call("add_group_members", chat, "json:" + json.dumps([ben.address, noa.address]))
    for who in (ben, noa):
        until(f"{who.name} is not in the group", 300, lambda: who.knows(chat))
    time.sleep(5)
    addresses = {who.name: who.address for who in people}
    kills, slowest, sent = int(os.environ.get("KILLS", 12)), [0], []

    def live(who, times):
        for n in range(times):
            text = f"{who.name} {n}"
            try:
                # A change to the group is queued for longer than a message.
                if who is ana and n % 3 == 0:
                    who.call("set_group_metadata", chat, f"killed {n}", "")
                who.call("send_message", chat, text)
                sent.append((who, text))
            except Failed as e:
                # Another change, or a commit that the group waits for.
                if "under way" not in str(e) and "pending" not in str(e):
                    raise
            time.sleep(random.uniform(0, 2))
            who.kill()
            started = time.time()
            who.start()
            who.online()
            slowest[0] = max(slowest[0], time.time() - started)
            if who.address != addresses[who.name] or not who.knows(chat):
                raise Failed(f"{who.name} lost the account or the group after {n + 1} times")

    with concurrent.futures.ThreadPoolExecutor() as pool:
        share = [(kills + 2 - i) // 3 for i in range(3)]
        for done in [pool.submit(live, who, times) for who, times in zip(people, share)]:
            done.result()
    for who, text in sent:
        if not who.message(chat, text):
            raise Failed(f"{who.name} doesn't have their own {text!r} any more")
    for who in people:
        who.says(chat, f"{who.name} is still here", *(other for other in people if other is not who), seconds=180)
    for who in people:
        texts = who.texts(chat)
        if twice := {t for t in texts if texts.count(t) > 1}:
            raise Failed(f"{who.name} got {twice} twice")
    lacks = [f"{other.name} lacks {text!r}, which is {who.status(chat, text)}" for who, text in sent for other in people
             if other is not who and text not in other.texts(chat)]
    if any("delivered" in lack for lack in lacks):
        raise Failed("; ".join(lacks))
    return (f"after {kills} times killed while writing, everybody is back within {slowest[0]:.0f} s and the group goes on; "
            f"of {len(sent)} messages {len({l.split(chr(39))[1] for l in lacks})} didn't reach everybody, and none of those says delivered")


def check_unconfirmed(ana, ben, lou, noa):
    """Ben ends as soon as he has a message, before his app says so."""
    chats = {"direct": direct(ana, ben), "group": ana.call("create_group_conversation", "unconfirmed", "")}
    ana.call("add_group_members", chats["group"], "json:" + json.dumps([ben.address]))
    until("ben is not in the group", 300, lambda: ben.knows(chats["group"]))
    time.sleep(5)
    rounds, last = int(os.environ.get("KILLS", 12)) // 2, {}
    for n in range(rounds):
        for kind, chat in chats.items():
            ana.call("send_message", chat, f"{kind} {n}")
            while f"{kind} {n}" not in ben.texts(chat):
                time.sleep(0.05)
            ben.kill()
            ben.start()
            ben.online()
    for kind, chat in chats.items():
        # He doesn't write. His app alone has to say it.
        lacks = lambda: [f"{kind} {n}" for n in range(rounds) if ana.status(chat, f"{kind} {n}") != "delivered"]
        try:
            until("", 300, lambda: not lacks())
        except Failed:
            raise Failed(f"after 300 s ana isn't told that ben has {lacks()}") from None
        texts = ben.texts(chat)
        if [t for t in texts if t.startswith(kind)] != [f"{kind} {n}" for n in range(rounds)]:
            raise Failed(f"{kind}: ben has {texts}")
    return f"{2 * rounds} messages, each got right before its reader was killed, are all delivered"


def check_resend(ana, ben, lou, noa, boot):
    chats = [(direct(ana, other), other) for other in (ben, lou)]
    boot.stop()
    time.sleep(3)
    for chat, other in chats:
        ana.call("send_message", chat, "anyone?")
    for chat, other in chats:
        until(f"the message to {other.name} didn't fail", 90, lambda: ana.status(chat, "anyone?") == "failed")
    boot.start()
    boot.serve()
    until("ana is not online again", 120, lambda: ana.call("status")["delivery_state"] == "online")
    time.sleep(10)
    for chat, other in chats:
        if ana.status(chat, "anyone?") == "failed":
            ana.call("resend_message", chat, ana.message(chat, "anyone?")["message_id"])
        until(f"{other.name} didn't get it", 90, lambda: "anyone?" in other.texts(chat))
        other.says(chat, "here", ana)
        until("it is not delivered", 30, lambda: ana.status(chat, "anyone?") == "delivered")
        if other.texts(chat).count("anyone?") != 1:
            raise Failed(f"{other.name} got it twice")
    return "a message that failed without a network arrives once after resend_message"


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
    "status": check_status,
    "replies": check_replies,
    "changes": check_changes,
    "identities": check_identities,
    "restart": check_restart,
    "group-ours": lambda ana, ben, lou, noa: group(ana, ben, "ours"),
    "group-run": check_group_run,
    "group-made-here": lambda ana, ben, lou, noa: group(ana, lou, "made here"),
    "group-made-there": lambda ana, ben, lou, noa: group(lou, ben, "made there"),
    "killed": check_killed,
    "unconfirmed": check_unconfirmed,
    "resend": check_resend,
}
# These disturb the others, by ending people's daemons or taking the network down, so they run once the others are done.
LAST = {"killed": False, "unconfirmed": False, "resend": True}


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
        boot = Boot(logosctl, root, "boot", "delivery_module", needed, {})
        daemons.append(boot)
        boot.config = config(nodekey=BOOT_KEY, store=True, **{"tcp-port": port})
        boot.serve()
        env = {"LOGOS_CHAT_DELIVERY_CONFIG_PATH": f"{root}/delivery.json", "LOGOS_CHAT_CONTACT_REGISTRY_URL": registry()}
        people = []
        for name, module in (("ana", OURS), ("ben", OURS), ("lou", THEIRS), ("noa", OURS), ("kim", OURS)):
            people.append(Person(logosctl, root, name, module, [*needed, chat[module]], env))
            daemons.append(people[-1])
            people[-1].online()
        print("ana, ben, noa and kim run this fork, lou Logos' release 0.4.1", flush=True)
        def report(name, check):
            try:
                found, works = check(), True
            except Failed as e:
                found, works = e, False
            if works == (name in KNOWN):
                bad.append(name)
            says = ("WORKS NOW" if name in KNOWN else "ok") if works else ("known" if name in KNOWN else "FAIL")
            print(f"{says:<6}{name}: {found}", flush=True)

        with concurrent.futures.ThreadPoolExecutor() as pool:
            *four, kim = people
            with_whom = lambda name: (four[0], four[1], four[3], kim) if name == "group-run" else four
            running = {pool.submit(CHECKS[name], *with_whom(name)): name for name in names if name not in LAST}
            for done in concurrent.futures.as_completed(running):
                report(running[done], done.result)
        for name, with_boot in LAST.items():
            if name in names:
                report(name, lambda: CHECKS[name](*four, *[boot] * with_boot))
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
