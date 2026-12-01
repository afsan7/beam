# Beam

Beam sends files and folders directly from one computer to another. There is no
upload, no account, and no size limit: the data goes peer to peer over an
encrypted WebRTC connection, and every byte is checked with SHA-256 before it is
saved.

```console
$ beam send holiday-photos/
On the other computer, run:

    beam receive 42-harbor-lantern
```

```console
$ beam receive 42-harbor-lantern
Incoming: 312 files, 4.1 GiB
  holiday-photos/                       312 files, 4.1 GiB
Accept? [y/n]: y
Receiving 312 files, 4.1 GiB
Received 312 files, 4.1 GiB in 41.2s (101.9 MiB/s)
```

- **Direct and encrypted.** Files never pass through a server. Connections use
  DTLS, as WebRTC does.
- **Verified.** Each 32 MiB piece of every file is hashed with SHA-256. The
  sender reports success only after the receiver confirms that every file is
  saved.
- **Safe to receive.** Beam asks before saving anything, never overwrites an
  existing file or folder, and refuses paths that would escape the folder you
  chose.
- **Fast.** Beam spreads large transfers over several connections at once.
- **Works on most networks.** It finds a direct route through NAT, and can use
  a TURN relay where no direct route exists.

## Install

Beam needs [Go](https://go.dev/dl/) 1.25 or newer. From a checkout:

```sh
go build -o beam ./cmd/beam
```

Once released, `go install github.com/afsan7/beam/cmd/beam@latest` also works.

Run `beam version` to check.

## Sending files

There are two ways for the two computers to find each other: with a **pairing
code** if you have a pairing server, or by **copying and pasting** two short
blocks of text if you don't.

### With a pairing code

You need a pairing server address (see [Running a pairing server](#running-a-pairing-server)).
Give it with `--server`, the `BEAM_SERVER` environment variable, or the
[config file](#config-file).

On the sending computer:

```sh
beam send --server beam.example.com report.pdf photos/
```

Beam prints a code such as `42-harbor-lantern`. On the receiving computer:

```sh
beam receive --server beam.example.com 42-harbor-lantern
```

A code works once. If someone enters a wrong code, the code stops working, so
it can't be guessed. Start again with `beam send` for a new code.

### By copy and paste

With no pairing server, the computers exchange two blocks of text:

1. Run `beam send file.zip`. It prints an **offer**, one long line.
2. Run `beam receive` on the other computer and paste the offer.
3. `beam receive` prints a **reply**. Paste it back into `beam send`.

Send the text any way you like, for example by chat or email. Neither block
contains your files or anything secret. To copy and paste even when a pairing
server is set, add `--manual` on both sides.

### What gets sent

- Give any mix of files and folders: `beam send notes.txt photos/ music/`.
- A folder is sent whole, including empty subfolders and file permissions.
- Inside folders, **symbolic links, special files, and unreadable items are
  skipped**, and Beam lists what it skipped. A link you name directly is
  followed.
- If a file changes while it is being sent, the transfer stops rather than send
  a mix of old and new data.

## Receiving files

`beam receive` saves into the current folder. Use `--out` (`-o`) to choose
another.

- Before anything is written, Beam shows what is coming and asks
  `Accept? [y/n]`. Use `--yes` (`-y`) to accept without asking.
- **Nothing is ever overwritten.** If `report.pdf` exists, the new file is saved
  as `report-1.pdf`. If `photos/` exists, the incoming folder becomes
  `photos-1/`.
- Files are written to a hidden `.beam` folder first, and appear under their
  real names only once verified.

### Resuming

If a transfer is interrupted (the connection drops, a laptop sleeps, someone
presses Ctrl-C), the receiver keeps what it already verified and says how much:

```
Kept 12.4 GiB already received. Send the same files again within 7 days to resume (receive with --no-resume to start over).
```

Run the same `beam send` again to the same folder and it continues where it
stopped, saving into the same folders as before:

- **Nothing kept is trusted blindly.** The receiver re-reads every piece it
  kept and sends its SHA-256; the sender compares it with its own files. Only
  exact matches are skipped. A piece damaged on disk, or a file changed since
  the first attempt, is simply sent again.
- **Same files only.** Resuming happens when the same files (same names,
  sizes and modification times) go to the same folder.
- **Your edits are safe.** A file you edited after the first attempt saved it
  is never overwritten; the sender's version is saved next to it as
  `name-1.ext`.
- **Clearing up.** Kept pieces are deleted after 7 days, or as soon as the
  transfer completes. `beam receive --no-resume` starts over and keeps nothing
  if that attempt fails.
- **When pieces aren't kept.** After a protocol violation, a checksum failure,
  or a disk error, that attempt's new pieces are not kept (anything kept
  earlier still is).
- **Two receivers at once.** If the same files are being received into the
  same folder by another `beam receive` that is still running, the second one
  starts fresh and leaves the first one's pieces alone.

## Running a pairing server

A pairing server lets two computers find each other with a short code. It only
passes encrypted connection details between them; files never go through it.

```sh
beam server --listen :8080
```

Clients then use `--server ws://your-host:8080`.

For use over the internet, put it behind a TLS proxy. For example, with
[Caddy](https://caddyserver.com):

```
# Caddyfile
beam.example.com {
    reverse_proxy 127.0.0.1:8080
}
```

```sh
beam server --listen 127.0.0.1:8080 --trust-proxy
```

Clients then use `--server beam.example.com`. An address with no scheme means
`wss://` (TLS), or `ws://` if it names a port other than 443. To serve TLS
directly, use `--tls-cert` and `--tls-key`, and give clients a `wss://`
address.

The server can't read or change what the two sides exchange:

- **It never sees the code.** Each code's number is all it knows; the words
  are used by the two computers alone, to agree on a key with the CPace
  password-authenticated key exchange.
- **Everything is sealed.** Messages are encrypted with ChaCha20-Poly1305
  under that key. A server that alters a message is detected.
- **One guess per code.** A wrong code is detected by both sides and ends the
  code, so it can't be guessed online either.
- **Limits:** codes expire after 30 minutes (`--code-lifetime`), and the server
  limits connections per client and overall.

| Flag | Default | Meaning |
| --- | --- | --- |
| `--listen` | `:8080` | address to listen on |
| `--tls-cert`, `--tls-key` | | serve `wss://` directly |
| `--code-lifetime` | `30m` | how long a code waits for its receiver |
| `--trust-proxy` | off | rate-limit by the address your proxy adds in `X-Forwarded-For`; only use behind a proxy |
| `--quiet` | off | don't log codes being opened and paired |

## Networks and relays

Beam tries every route at once and uses the best one that works. After
connecting it tells you which:

- **Connected directly over a private network.** The two computers are on the
  same network, or a VPN such as Tailscale.
- **Connected directly across the internet.** A STUN server (Google's, by
  default) told each side its public address.
- **Connected through a TURN relay.** For networks that block direct
  connections. The data is still end-to-end encrypted.

If the two computers can't reach each other, Beam suggests a TURN relay. Only
one side needs one:

```sh
export BEAM_TURN_PASSWORD='…'
beam send --turn turn:turn.example.com:3478 --turn-user alice file.zip
```

- `--relay-only` sends everything through the relay. This is useful for
  testing, or to keep the other side from learning your IP address.
- `--no-stun` stops Beam contacting a STUN server, leaving only local
  addresses and any relay.
- `--stun URL` uses a different STUN server.

Passwords are never taken from the command line, so they don't end up in your
shell history.

### Config file

Keep settings in a JSON file instead of typing them each time. The file lives
at `~/Library/Application Support/beam/config.json` on macOS,
`~/.config/beam/config.json` on Linux, and `%AppData%\beam\config.json` on
Windows. Use `--config` or `BEAM_CONFIG` to point elsewhere.

```json
{
  "server": "beam.example.com",
  "stun": ["stun:stun.l.google.com:19302"],
  "turn": [{"url": "turn:turn.example.com:3478", "username": "alice", "password": "secret"}],
  "relay_only": false
}
```

Beam warns if a config file holding a password can be read by other users
(fix it with `chmod 600`). Run `beam config` to see the settings Beam will use,
without the password.

Settings are taken from flags first, then environment variables, then the
config file:

| Setting | Flag | Environment | Config file |
| --- | --- | --- | --- |
| Pairing server | `--server` | `BEAM_SERVER` | `server` |
| STUN servers | `--stun` (repeatable) | `BEAM_STUN` (comma-separated) | `stun` |
| No STUN | `--no-stun` | `BEAM_NO_STUN=true` | `no_stun` |
| TURN relays | `--turn` (repeatable) | `BEAM_TURN` | `turn` |
| TURN username | `--turn-user` | `BEAM_TURN_USERNAME` | per relay |
| TURN password | | `BEAM_TURN_PASSWORD` | per relay |
| Relay only | `--relay-only` | `BEAM_RELAY_ONLY=true` | `relay_only` |

A password is only ever used with the username it belongs to. A relay in the
config file uses the credentials written next to it. The environment fills in
a missing password only when that can't be ambiguous.

## Scripting

- **stdout carries only the code or offer.** Everything else (prompts,
  progress, messages) goes to stderr, so you can capture or pipe the code.
- **`--json`** writes one JSON event per line to stdout:

  | Event | Meaning |
  | --- | --- |
  | `code`, `offer`, `reply` | the text the other side needs |
  | `status`, `notice` | what is happening, and how it connected |
  | `start` | the transfer began (`files`, `total`) |
  | `progress` | bytes so far, at most four times a second |
  | `file` | a file was confirmed (`path`, `saved`, `bytes`) |
  | `done` | everything was confirmed (`files`, `bytes`, `seconds`) |
  | `error` | why it failed (`message`) |

- **`--quiet`** (`-q`) prints only errors.

### Exit codes

| Code | Meaning |
| --- | --- |
| 0 | every file was confirmed saved on the receiving computer |
| 1 | the transfer failed; the message says why |
| 2 | wrong command, flags, or settings |
| 3 | the receiver declined |
| 130 | interrupted with Ctrl-C |

## Command reference

```
beam send [flags] <file or folder>...
beam receive [flags] [code]
beam server [flags]
beam config [flags]
beam version
beam help
```

Flags for `send` and `receive`:

| Flag | Default | Meaning |
| --- | --- | --- |
| `--server` | | pairing server, for short codes |
| `--manual` | off | copy and paste even if a pairing server is set |
| `--parallel` (send) | `4` | connections to use at once (1–8) |
| `--out`, `-o` (receive) | `.` | folder to save into |
| `--yes`, `-y` (receive) | off | accept without asking |
| `--no-resume` (receive) | off | start over instead of continuing an interrupted transfer |
| `--json` | off | JSON events on stdout |
| `--quiet`, `-q` | off | print only errors |
| `--connect-timeout` | `30s` | how long to wait for the connection once both sides are ready |
| `--idle-timeout` | `60s` | give up if no data moves for this long |
| `--stun`, `--no-stun`, `--turn`, `--turn-user`, `--relay-only`, `--config` | | see [Networks and relays](#networks-and-relays) |

`beam help` and `beam <command> -h` print the same information.

## How it works

1. The two sides exchange WebRTC session descriptions, either through the
   pairing server, sealed with the key from the code, or by copy and paste.
2. They connect peer to peer, trying local addresses, STUN-discovered public
   addresses, and any TURN relay.
3. The sender offers a list of files and folders. Nothing is written until the
   receiver accepts.
4. Files are cut into 32 MiB segments, sent over up to four connections at
   once, and each segment is checked against its SHA-256 on arrival.
5. Each file is synced to disk and given its final name, then acknowledged. The
   sender reports success only when every file has been acknowledged.
6. If the transfer stops early, the receiver keeps what it verified. The next
   attempt with the same files offers those pieces' hashes, and the sender
   skips the ones that match.

Both sides must run the same protocol version; `beam version` shows it. A
mismatch is reported plainly instead of failing midway.

## Limitations

- **A receiver killed outright on its first attempt keeps nothing to resume.**
  Progress is recorded when a transfer stops normally (a dropped connection,
  Ctrl-C, an error). After that, even a crash during a later attempt keeps
  what was recorded. Leftover pieces are deleted after 7 days.
- **No failover between connections.** If one of the parallel connections
  breaks after it has carried data, the transfer stops. All the connections
  follow the same network path, so they usually fail together anyway.
- **Durability on macOS.** "Saved" means the data was handed to the drive with
  `fsync`. A power cut that also empties the drive's own cache could lose a
  file Beam already confirmed. Most file-transfer tools give this guarantee or
  less.
- **Pairing codes need a server you run.** There is no public Beam pairing
  server. Copy and paste works without one.
- **Pairing codes are deliberately short.** They have 16 bits of randomness,
  which is safe because a wrong guess ends the code: an attacker gets one try
  in 65,536.

## Troubleshooting

| Problem | What to try |
| --- | --- |
| "timed out connecting to the other side" | The computers can't reach each other directly. Add a TURN relay on either side. |
| "no connection: either the sender has not used this reply…" | The sender must paste the receiver's reply, or the network needs a relay. |
| "that code did not work" | Check the spelling. Codes work once and expire after 30 minutes; ask for a new one. |
| "someone entered a wrong code" | Someone mistyped (or guessed) your code, so it was ended for safety. Run `beam send` again. |
| A pasted offer is cut short | Some terminals limit a pasted line to 1024 characters. Use a pairing code, or save the offer to a file and run `beam receive --yes < offer.txt`. |
| Slow transfer | Check the "Connected …" line. A relay is slower than a direct path. Try `--parallel 8` on fast networks. |
