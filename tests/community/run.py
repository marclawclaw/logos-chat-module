#!/usr/bin/env python3
"""Checks that people chat on a network of their own, run by community/'s server, and that nothing leaves it.

Two people join with the server's invitation.json, each in a logosctl daemon of their own, where the environment names a
contact registry and a delivery config that don't exist. One of them goes to one of Logos' networks and comes back. Needs
Linux, Nix with flakes, and Python 3, and takes about two minutes. OURS names another flake than this checkout.
"""
import json, os, shutil, subprocess, sys, tempfile, time
from pathlib import Path

sys.dont_write_bytecode = True
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "interop"))
from run import LOGOSCTL, NEEDED, OURS, REPO, Failed, Person, built, direct, free_port, registry, until


class Member(Person):
    def join(self, config):
        self.call("init", "json:" + json.dumps(config))

    def state(self, wanted, seconds=90):
        until(f"{self.name}: delivery isn't {wanted}", seconds, lambda: self.call("status")["delivery_state"] == wanted)
        self.address = self.call("get_address")
        return self.call("status")


def check(ana, ben, invitation, server):
    network = {k: v for k, v in invitation.items() if k not in ("phi_chat_network", "name")}
    private, logos = {"private_network": network}, {"delivery_preset": "logos.dev"}
    ana.refused("no mix nodes", "init", "json:" + json.dumps(private | {"anonymity": "required"}))
    for one in (ana, ben):
        one.join(private)
        if one.state("online")["private_network"] != network["id"]:
            raise Failed(f"{one.name}'s status doesn't name the network")
    chat, address = direct(ana, ben), ana.address
    print("ok    both are on the network, and text goes both ways", flush=True)

    ana.refused("another network", "init", "json:" + json.dumps(logos))
    ana.call("shutdown")
    # It makes an account, and the registry that the environment names isn't there.
    ana.refused("", "init", "json:" + json.dumps(logos))
    if ana.call("list_accounts"):
        raise Failed("the accounts of the private network are there on Logos' network")
    ana.env |= {"LOGOS_CHAT_CONTACT_REGISTRY_URL": registry(), "LOGOS_CHAT_DELIVERY_CONFIG_PATH": ""}
    ana.stop(), ana.start()
    ana.join(private), ana.state("online"), ana.call("shutdown")
    ana.join(logos)
    detail = ana.state("error")["detail"]
    if "another network" not in detail or ana.address in ("", address) or ana.call("list_conversations"):
        raise Failed(f"on Logos' network: {detail!r}, {ana.address}")
    print("ok    the private network's node carries nothing of Logos' network, where the account is another", flush=True)

    ana.stop()
    ben.call("send_message", chat, "while you were away")
    ana.start()
    ana.join(private), ana.state("online")
    if ana.address != address:
        raise Failed("the account is another after coming back")
    until("what was sent meanwhile didn't come", 60, lambda: "while you were away" in ana.texts(chat))
    ana.says(chat, "back again", ben)
    print("ok    coming back, the account, the chat and what was sent meanwhile are there", flush=True)

    server.terminate()
    server.wait()
    ana.refused("", "create_account", "Late", "false")
    for log in ana.home.rglob("*.log"):
        if network["directory"].rsplit("/", 1)[1] in log.read_text(errors="replace"):
            raise Failed(f"the directory's secret is in {log}")
    print("ok    the logs keep the directory's secret out, also when it can't be reached", flush=True)


def main():
    here = os.environ.get("OURS", f"git+file://{REPO}")
    logosctl = built(f"{LOGOSCTL}#ctl") + "/bin/logosctl"
    server = built(f"{here}#community-server") + "/bin/phi-community-server"
    packages = [next(Path(built(f"{here}#{name}")).glob("*.lgx")) for name in (*(f"{n}-lgx" for n in NEEDED), "lgx")]
    root, people = Path(tempfile.mkdtemp(prefix="chat-community-", dir="/tmp")), []
    ports = ["--node-port", str(free_port()), "--directory-port", str(free_port())]
    with (root / "server.log").open("w") as log:
        running = subprocess.Popen([server, "--data", str(root / "server"), "--name", "Test family", "--address", "127.0.0.1", *ports],
                                   stdout=log, stderr=log)
    try:
        file = root / "server/invitation.json"
        until("no invitation; see server.log", 60, file.exists)
        nowhere = {"LOGOS_CHAT_DELIVERY_CONFIG_PATH": "/nowhere.json", "LOGOS_CHAT_CONTACT_REGISTRY_URL": "http://127.0.0.1:9"}
        for name in ("ana", "ben"):
            people.append(Member(logosctl, root, name, OURS, packages, nowhere))
        check(*people, json.loads(file.read_text()), running)
    except Failed as e:
        print("FAIL ", e)
        return 1
    finally:
        for one in people:
            subprocess.run([logosctl, "--config-dir", f"{one.home}/logos", "daemon", "stop"], env=one.env, capture_output=True)
        running.terminate()
        running.wait()
        if os.environ.get("KEEP"):
            print("kept", root)
        else:
            shutil.rmtree(root, ignore_errors=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
