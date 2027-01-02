# φ Chat Module

> [!IMPORTANT]
> **This is marclawclaw's fork (φ) of [logos-co/logos-chat-module](https://github.com/logos-co/logos-chat-module),**
> not the Logos original, and not reviewed or endorsed by Logos.
>
> - Its module ID is `phi_chat_module`, so it can be installed beside Logos' own `chat_module`.
> - It keeps its account and chats in a folder of its own. An account made with `chat_module` does not carry over:
>   you start with a new address, and the people you chat with need it.
> - The two can't take over each other's data. Both use the one `delivery_module`, and so the same network.

## What differs from the original

The aim is to stay compatible with the original. A change that the people you chat with could notice has to be listed here.

| Change | For people who use the original |
|---|---|
| Module ID, display name and docs | Nothing |
| `get_messages` gives received messages their `message_id` too | Nothing |
| Text that arrives in libchat's `message-types` envelope, as `chat-cli` sends it, is read. Text still goes out without one, unless it is a reply | Nothing |
| **Chats and groups go on after a restart.** What was sent meanwhile is fetched from the Store nodes. The original starts over as a new installation each time | They can go on writing in the same chat |
| **Direct chats between two users of this fork are DirectV2**, libchat's newer kind, which confirms each message. An entry in the account's public log says who can read those (`phi-chat.direct-v2`). With everyone else a direct chat is a DirectV1, as ever | Nothing: they ignore the entry. Anyone who reads the log can tell that the account uses this fork |
| Each sent message has a status, and can be sent again: `status`, `delivered_to`, `resend_message` and `message_status_changed` | The same message a second time, which they drop |
| **Replies**: `send_reply` and `in_reply_to`, in libchat's own envelope | **They see the text of a reply inside a line of garbled characters** |
| **Reactions**: `set_reaction`, `reactions` and `reactions_changed`. libchat has no format for them, so the content type `text/x-reaction` is ours | **They see a line of garbled text for each reaction**, set or taken back. `chat-cli` shows "Reacted with" and the emoji |
| **Editing and deleting for everybody**: `edit_message`, `delete_messages`, `edited`, `deleted` and `message_changed`. libchat has no format for them, so the content types `text/x-edit` and `text/x-deletion` are ours | **They keep the first words, and what was deleted**, and see a line of garbled text for each edit and deletion. `chat-cli` shows "Edited:" and the new words, or "Deleted a message". So it is with this fork before 0.5.0 |
| **Disappearing messages**: `set_disappearing`, `mark_read`, `disappears_at_ms` and `messages_disappeared`. The choice travels as the content type `text/x-disappearing`, and each message that is to go carries its time in a field `timer` that our `logos-chat` adds to libchat's envelope | **Nothing disappears for them**, and they see each such text inside a line of garbled characters. `chat-cli` and this fork before 0.5.0 show the text as ever, and keep it |
| **Typed messages**, such as images: `send_typed_message`, `get_typed_messages` and `typed_message_received` | **They see a line of garbled text for each typed message we send.** `chat-cli` shows its fallback line instead. The format is libchat's own, unchanged |
| Several accounts side by side, and temporary ones: `create_account` and the calls beside it | Nothing: each is an account like any other |
| **Hiding where messages come from**: `anonymity` in `init`'s config, off unless asked for. At `"required"`, a payload over 2,600 bytes goes out in parts that only this fork puts together | Short messages arrive as ever. **With someone who has it at `"required"`, they can't start a chat or receive a long message**: they don't see what came in parts |
| **Private networks**: `private_network` in `init`'s config, and the [server](community/README.md) that runs one | Nobody on another network can be reached from one, nor reach its members |
| **Running a group**: `set_group_metadata` renames it, `remove_group_members` takes people out, and `list_pending_group_changes` and `group_change_failed` tell what became of a change | They see the new name, and who was removed is out |
| **Admins**: `set_member_role`, `set_invite_policy`, `own_role`, `invite_policy` and a member's `role`. Whoever makes a group is its admin. libchat has no roles, so they travel in a part of the group's data that it skips | **Their app knows no roles.** They can rename the group, invite and remove whoever they are, and our members follow. Where everybody runs this fork, each installation refuses what its author had no right to do. Only an admin can invite someone who uses the original |
| **Several computers for one account, and a backup**: `save_backup`, `restore_backup`, `list_devices`, `remove_device` and `rejoin_account`. Each start of the original takes every other installation off the account; ours takes off only one whose keys are lost. Members invite a person's new computer to their groups by themselves, through a group proposal of ours (`0xFF04`, and the account's log in `0xFF03`) that is used only where everybody's app knows it | They write to somebody with two computers as to anyone. **A direct chat with them is open only on the computers the person had when it began**, and on a new one it starts anew. In a group with them, only an admin's app can let a new computer in. Anyone who reads the log can tell how many computers an account has |
| **Leaving a group for good**: `leave_group`. libchat has no such thing, so it is a signed request of ours, on which a member's installation removes who asked. `left` tells it from being removed | Their app ignores the request and applies the removal. **With nobody but them left in the group, it goes on listing who left** |
| **Groups.** Not a change of ours: libchat changed its group protocol after the original's 0.4.1, and this fork follows libchat's development version | **Groups don't work with release 0.4.1.** Its people join a group made here, but neither side gets the other's messages, and ours can't join a group made there. Direct chats work |

A Rust [Logos Module](https://github.com/logos-co/logos-liblogos) that wraps
[libchat](https://github.com/logos-messaging/logos-chat) and exposes
e2e-encrypted chat over the Logos IPC bus. Loaded as a `cdylib` module by
`liblogos_core`; depends on `delivery_module` at runtime (declared in
`metadata.json`).

A companion QML UI App lives in
[`logos-chat-ui`](https://github.com/logos-co/logos-chat-ui).

## Build

```bash
nix build .#phi_chat_module    # the full Qt plugin
```

`nix build` is the entry point and needs no manual hash bookkeeping:
`logos-module-builder` runs `logos-lidl-gen` to emit the module-impl scaffold,
fetches the Cargo deps recorded in `rust-lib/Cargo.lock`, and compiles the
staticlib. It resolves delivery's contract from the pinned flake input, so
the generated client matches the delivery module at build time. Bumping the
`libchat` pin is just `cargo metadata` (or `cargo update
-p`) to refresh `rust-lib/Cargo.lock`; the next `nix build` picks it up.

For a bare `cargo build`, first run `nix run .#generate`. It materialises the two
gitignored inputs `rust-lib/` references into the working tree: the SDK source
tree (`logos-rust-sdk-src/`) and the generated scaffold (`rust-lib/generated/`),
both from the rev the builder pins. Then cargo works in `rust-lib/` directly:

```bash
nix run .#generate                                          # stage SDK source + scaffold
cargo build --release --manifest-path rust-lib/Cargo.toml   # Rust staticlib only
```

`cargo` requires `pkg-config`, `perl`, and a C toolchain — `libchat`'s
storage/crypto stack pulls in `openssl-src`, which compiles OpenSSL from source.

## API

The contract consumers call is
[`rust-lib/chat_module.lidl`](rust-lib/chat_module.lidl) (`interface: cdylib`) —
the single source of truth. It declares the records the module exchanges, the
methods it answers and the events it emits, and every client is generated from
it: `metadata.json#codegen` drives `logos-lidl-gen` to produce this module's own
implementation scaffold, and a consumer runs the same generator over the same
file to get a typed caller.

The API reference, which `make docs` builds,
is rendered from that contract, so it cannot drift from it, and alongside it are
the internal docs: how the module is put together, and what it logs. For a
walk-through of the calls in order, with working code, see
[building a module that uses the Chat module API](https://docs.logos.co/messaging/chat-module/build-logos-module-that-uses-chat-module-api).
See [Documentation](#documentation) below to build the site locally.

## Runtime

End-to-end chat needs a `delivery_module` available to the host at runtime; the
flake pins [`logos-delivery-module`](https://github.com/logos-co/logos-delivery-module)
master, which runs logos-delivery master after v0.41.0-rc.2. `delivery_module`
requires `rln_module`, which brings `rln_lez_module` and
`membership_allocation_client_module`, so all three must be installed beside it
on every network; the flake re-exports them as `.#rln_module-lgx`,
`.#rln_lez_module-lgx` and `.#membership_allocation_client_module-lgx`.
`logos.test` runs relay RLN, so sending there also needs an RLN membership (see
delivery's
[RLN guide](https://github.com/logos-co/logos-delivery-module/blob/master/docs/pages/rln.md)).
`logos.dev` runs without RLN. The RLN chain has no Windows build, so the shipped
`delivery_module` does not load on Windows yet; `phi_chat_module`'s Windows CI runs
against an RLN-optional test build of `delivery_module`.
Load `phi_chat_module` via `logoscore` or Basecamp.

Bring-up is `init(config)`, taking a `ChatConfig` record whose every field is
optional: `delivery_preset` (empty or absent → `logos.test`), `private_network`,
`log_level` and `anonymity`.
What it does, and how you learn the module is ready, is on
[`init`](https://github.com/marclawclaw/logos-chat-module/blob/master/rust-lib/chat_module.lidl)
in the API reference.

The first `init` makes the module's account and keeps its key in the instance
directory, so the address `get_address` reports and the name `set_display_name`
gives it outlive a restart. libchat's state is beside it, in `identity.db`, so
conversations go on too, and what was sent meanwhile is fetched from the
network. Both are encrypted under a random key in the system keyring (GNOME Keyring or
KWallet), or in a file beside them where no keyring can be reached, which protects
little. `get_status` says which, in `key_in`, and the key moves once there is a keyring.

An account can run on several computers. `save_backup` writes it to a file under a
passphrase, and `restore_backup` runs it from that file on another computer, or on a
new one after the old was lost. Each computer is an installation of its own, with its
own conversation keys: the file holds the account's key, the messages and the labels,
and the other members' apps let the new computer in to the conversations. Read state
isn't shared, and what was written between the backup and then is not recovered.

`create_account` adds further accounts, which run beside that one over the same
delivery node. One that is kept lives in `accounts/<address>` in the instance
directory and starts with every `init`. A temporary one is held in memory and
gone after `remove_account` or `shutdown`. What keeps them apart, and what still
links them, is on
[`create_account`](https://github.com/marclawclaw/logos-chat-module/blob/master/rust-lib/chat_module.lidl).

A generated client passes the record itself. From the CLI, prefix the record's
JSON with `json:` so `logoscore call` sends it as an object:

```bash
logoscore call phi_chat_module init 'json:{"delivery_preset":"logos.test","log_level":"debug"}'
```

With `"anonymity":"required"` the module sends only through the delivery
network's mix, which hides the network address a message came from, and a
message that finds no route there fails instead of going out openly. What that
covers, what it doesn't and what it costs is on `init`'s page too.
`status().anonymity` reports what the delivery node really does.

A family or community can run a network of its own, with its own delivery node and
contact directory: [`community/`](community/README.md) has the server.
`private_network` joins one. Each network has accounts and chats of its own, so
nothing of an account reaches a network it wasn't made on.

Two environment variables, read at `init` from the environment the module
process inherits from its host, point the module at other infrastructure, unless `private_network` is given:

| Variable | Effect |
|---|---|
| `LOGOS_CHAT_DELIVERY_CONFIG_PATH` | Path to a JSON file whose object is passed to `delivery_module`'s `createNode` as is, instead of the config built from `delivery_preset`. An unreadable file or one that is not a JSON object puts delivery in the `error` state. Its `messagingOverrides.anonymityLevel` decides how messages are sent; with `"anonymity":"required"` and a file that doesn't say `"Required"`, delivery goes to `error` and nothing is sent. |
| `LOGOS_CHAT_CONTACT_REGISTRY_URL` | Contact registry to publish to and resolve accounts from, instead of `https://devnet.chat-kc.logos.co`. |

For example, to join your own delivery nodes:

```bash
cat > delivery.json <<'EOF'
{
  "mode": "Core",
  "preset": "logos.dev",
  "messagingOverrides": {
    "entry-node": ["/ip4/203.0.113.10/tcp/30303/p2p/16Uiu2HAm..."],
    "storenode": "/ip4/203.0.113.10/tcp/30303/p2p/16Uiu2HAm..."
  }
}
EOF
LOGOS_CHAT_DELIVERY_CONFIG_PATH=$PWD/delivery.json logosctl daemon start
```

Keep the config in `delivery_module`'s layered shape (only `mode`, `preset`
and `messagingOverrides` at the top level), so the node picks its own ports.

## Doc-tests

The specs under [`doctests/`](doctests/) are executable usage tutorials: each
loads `phi_chat_module` into headless
[`logoscore`](https://github.com/logos-co/logos-logoscore-cli) daemons and
drives a real, end-to-end-encrypted exchange between them over the live
delivery network, documenting the module's API by example.
[`chat-module-exchange.test.yaml`](doctests/chat-module-exchange.test.yaml) is
the two-instance 1:1 round-trip;
[`chat-module-group.test.yaml`](doctests/chat-module-group.test.yaml) runs a
three-instance group conversation (create, grow member by member, fan-out
messages with sender attribution). They run on every PR via
[`.github/workflows/doctests.yml`](.github/workflows/doctests.yml) (the
[shared doctest CLI](https://github.com/logos-co/logos-doctest) builds the
commit under test), which also makes them an integration check. Run one locally
against latest master (add `--release-for logos-chat-module=<branch-or-sha>` to
pin it to a pushed commit instead):

```bash
nix run github:logos-co/logos-doctest -- run doctests/chat-module-exchange.test.yaml
```

CI runs them on a local delivery fleet rather than logos.dev, so a pull request
does not depend on a public fleet being up: [`doctests/fleet/`](doctests/fleet/)
starts a boot node and a Store node in docker, and
`LOGOS_CHAT_DELIVERY_CONFIG_PATH` points every daemon's `phi_chat_module` at them. A
nightly run on master joins logos.dev. Every run uses the devnet contact
registry. To run a spec on the local fleet:

```bash
docker compose -f doctests/fleet/docker-compose.yml up -d --wait
LOGOS_CHAT_DELIVERY_CONFIG_PATH=$PWD/doctests/fleet/delivery.json \
  nix run github:logos-co/logos-doctest -- run doctests/chat-module-exchange.test.yaml
docker compose -f doctests/fleet/docker-compose.yml down
```

## Checking against the original

`tests/interop/run.py` runs this fork and Logos' released `chat_module` side by side, on a network that only they are
in, and checks that text, groups, typed messages, replies and reactions work between them as the table above says. It
also has three of ours run a group between them, restarts one of ours to see its chats go on, and takes the network down
to see a message fail and be sent again. Run it after a change to the protocol or to the version of libchat.

## Mix test

[`tests/mix/run.py`](tests/mix/run.py) starts a delivery network with five mix
nodes on this machine, and two daemons that chat over it with
`"anonymity":"required"`. It checks that messages arrive, that each left
through the mix, and that with the mix nodes stopped a message is not sent and
is reported. It needs Linux, Python and `logosctl`, no docker and no network:

```bash
for p in lgx delivery_module-lgx rln_module-lgx rln_lez_module-lgx membership_allocation_client_module-lgx; do
  nix build ".#$p" -o "result-$p"
done
LOGOSCTL=$(command -v logosctl) CHAT=result-lgx DELIVERY=result-delivery_module-lgx \
  RLN=result-rln_module-lgx RLN_LEZ=result-rln_lez_module-lgx \
  ALLOCATION=result-membership_allocation_client_module-lgx python3 tests/mix/run.py
```

## Documentation

The module's documentation is the API reference generated from the contract, and the internal docs. Releases of
this fork publish it at <https://marclawclaw.github.io/logos-chat-module/>; until the first one, build it locally.

### Building the documentation

The site is `docs/lidl2rst.py` (API extraction from the `.lidl` contract) →
Sphinx (rendering), with the Markdown guides in `docs/pages/` pulled in via
myst-parser. Everything it needs is Python:

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -r docs/requirements-dev.txt

make docs            # build into docs/_build/html
make docs-preview    # rebuild and reload the browser as you edit
```

Publishing is automatic: `.github/workflows/docs.yml` deploys to the `gh-pages`
branch when a release is published, under `latest/` and the release tag. Pushing
to a branch builds the site and uploads it as a `docs-preview` artifact instead,
so a docs change can be previewed before it ships. Adding a new release to the
version dropdown means editing
[`docs/_root/switcher.json`](docs/_root/switcher.json).
