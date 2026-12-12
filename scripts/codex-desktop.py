#!/usr/bin/python3
"""Optional macOS CODEX_CLI_PATH launcher for the bundled Codex app-server."""
from __future__ import annotations

import os
import sys
from pathlib import Path
from typing import NoReturn


def launch(argv: list[str]) -> NoReturn:
    home = Path.home()
    cli = Path("/Applications/ChatGPT.app/Contents/Resources/codex-cli/CodexCLI.app/Contents/MacOS/codex")
    agents = home / ".local/bin/agents"
    env = os.environ.copy()
    env.pop("CODEX_CLI_PATH", None)
    env["CODEX_APP_RUNTIME_CLI_PATH"] = str(cli)
    # Only adapt the Desktop stdio app-server. Leave CLI commands, daemon
    # management, exec-server and explicit listeners on their native path.
    if ("app-server" in argv and "--analytics-default-enabled" in argv
            and not any(a.startswith("--listen") or a == "--stdio" for a in argv)
            and os.access(agents, os.X_OK)):
        args = argv.copy()
        # Desktop omits bundled MCP launch directories for custom CLI paths.
        node_repl = Path("/Applications/ChatGPT.app/Contents/Resources/cua_node/bin/node_repl")
        cwd = env.get("CODEX_HOME") or str(home / ".codex")
        if node_repl.is_file() and "--plugin-mcp-launch-cwd" not in args:
            args.extend(["--plugin-mcp-launch-cwd", "unified-computer-use@openai-bundled", "cua_repl", cwd])
        if node_repl.is_file() and "--mcp-launch-cwd" not in args:
            for server in ("node_repl", "artifact_session"):
                args.extend(["--mcp-launch-cwd", server, str(node_repl), cwd])
        os.execve(agents, [str(agents), "__internal", "codex-desktop", str(cli), *args], env)
    os.execve(cli, [str(cli), *argv], env)


if __name__ == "__main__":
    launch(sys.argv[1:])
