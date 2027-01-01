# A chat network of your own

`phi-community-server` runs a Logos Chat network for a family, a newsroom or a
community, apart from Logos' public ones. It is one program for one Linux
machine: a message node, the contact directory, and an invitation that members
load in the chat app.

## Run it

You need [Nix](https://nixos.org/download/) with flakes, and an address at which
members reach the machine: an IP address, or a host name that has an IPv4 address.

```bash
nix run --accept-flake-config github:marclawclaw/logos-chat-module#community-server -- \
  --name "Royer family" --address chat.example.org
```

The first time it builds the node, which takes about a quarter of an hour. Then
it says where `invitation.json` is. Send that file to everyone who should join,
in a way that nobody else can read.

Everything is kept in `./phi-community`, or in the folder that `--data` names.
Later starts need no other option. A changed name, address or port changes the
invitation too, so send it again. `--help` lists all options.

Members have to reach two TCP ports: 60000 for messages and 8080 for the
directory. On Fedora:

```bash
sudo firewall-cmd --permanent --add-port=60000/tcp --add-port=8080/tcp
sudo firewall-cmd --reload
```

If the machine is behind a router, forward both ports to it there.

## Keep it running

```bash
sudo "$(command -v nix)" build --accept-flake-config -o /opt/phi-community \
  github:marclawclaw/logos-chat-module#community-server
```

Write this to `/etc/systemd/system/phi-community.service`:

```ini
[Unit]
Description=Chat network of our own
Wants=network-online.target
After=network-online.target

[Service]
ExecStart=/opt/phi-community/bin/phi-community-server --name "Royer family" --address chat.example.org
DynamicUser=yes
StateDirectory=phi-community
StateDirectoryMode=0700
Restart=always
RestartSec=10

[Install]
WantedBy=multi-user.target
```

```bash
sudo systemctl daemon-reload
sudo systemctl enable --now phi-community
journalctl -u phi-community
sudo cat /var/lib/phi-community/invitation.json
```

To update, run the `nix build` again and restart the service.

## Put the directory behind HTTPS

Without it, whoever can watch a member's connection sees whom that member looks
up, and the token in the invitation that opens the directory. Run a proxy such as
Caddy on the same machine:

```
chat.example.org {
    reverse_proxy 127.0.0.1:8080
}
```

Then start the server once with `--directory-url https://chat.example.org`, open
ports 80 and 443 instead of 8080, and send the new invitation. Don't let the
proxy log the requests: their URLs hold the token and who was looked up.

## Backups

Stop the server and copy its folder, which is `/var/lib/private/phi-community`
with the service above. `network.json` is the part you can't do without: it makes
this the same network on another machine. If it is lost, everybody has to join a
new one. Keep the copy secret, as it holds the node's key.

## What you should know

- Whoever has the invitation can join, and pass it on. You can't put anyone out
  again. The only way is a new network: start with another `--data` folder and
  invite everyone but them.
- Whoever runs the server can't read the messages. They do see the members' IP
  addresses, who looks up whom, and when messages pass.
- Members can't reach people on other networks, and the other way round.
- "Hide where you write from" doesn't work here. It needs a mix network, and this
  one has none.
- It is for small groups. In a test with 14 people online at once, each message
  reached everyone within a second. With 30, three in ten did not arrive within
  six seconds.
- Nothing limits how much members store. Messages are deleted after 30 days,
  entries in the directory stay.
