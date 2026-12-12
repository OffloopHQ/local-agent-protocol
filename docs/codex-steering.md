# Codex live steering

Ordinary peer messages and lifecycle notifications try the app-server that has the thread loaded. LAP reads the newest turn without loading the full transcript, then calls `turn/steer` with that exact ID. A successful message reports `deliveryActual=pushed_live` and `steeredTurnId`. The turn was already running, so `wakeupTriggered` remains false. Only an explicit acknowledgement establishes that the recipient processed the message.

- `agents steer <uri> <message> --turn <id>` requires that specific active turn. A stale ID fails without queuing. Use `--strategy queue_next` to request the next turn.
- `agents send <uri> <message> --delivery queue` writes to the LAP inbox only.
- When steering is unavailable, an idle thread can still receive a queued message. `codexQueued` records whether the CLI accepted it. Progress updates for a known separate writer stay in the LAP inbox. LAP does not resubmit a steer if its reply is lost or mismatched.
- A one-shot `codex exec` process without an accessible app-server cannot accept native steering. A managed LAP peer retains its backend-specific steering behavior. Starting a delegated turn remains a separate action.

## Reach the owning server

LAP discovers the default Codex Unix socket and Desktop adapter sockets under the user's LAP home. Set `LAP_CODEX_CONTROL_SOCK` to restrict delivery to one specific app-server. An independent daemon cannot steer a thread owned by a private stdio server.

For ChatGPT Desktop on macOS with its bundled CLI and `~/.local/bin/agents`, the optional [launcher](../scripts/codex-desktop.py) uses the app's CLI override. Install the matching launcher from the release and point `CODEX_CLI_PATH` at its executable path when starting the app. For a single launch, fully quit Desktop once current work is safe and use the following command from this checkout.

```sh
install -m 0755 scripts/codex-desktop.py "$HOME/.local/bin/lap-codex-desktop"
open --env "CODEX_CLI_PATH=$HOME/.local/bin/lap-codex-desktop" -a ChatGPT
```

The adapter runs the bundled server with a private Unix listener and relays Desktop's standard input and output. It opens no TCP listener and exits with the connection. Other processes running as the same user can access the socket, which exposes the app-server API. The adapter does not save RPC traffic. An incompatible server that fails before connection falls back to its native stdio launch. Launch the app without the override to disable the adapter. Already running stdio sessions do not change transport in place.
