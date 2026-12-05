package cli

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/charmbracelet/fang"
	"golang.org/x/term"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/buildinfo"
)

// Execute runs the LAP CLI using Charm Fang for human-facing terminal sessions
// and bypasses Fang ANSI chrome for machine-readable (--json / --output json /
// mcp / hook-check / __internal / piped skill) invocations.
func Execute(ctx context.Context, args []string) error {
	root := NewRootCommand()
	if len(args) > 1 {
		root.SetArgs(args[1:])
	}

	if shouldBypassFang(args) {
		root.SilenceUsage = true
		root.SetOut(os.Stdout)
		root.SetErr(os.Stderr)
		runCtx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
		defer stop()
		if err := root.ExecuteContext(runCtx); err != nil {
			if requestedJSON(args) {
				_ = printJSONTo(os.Stderr, map[string]any{"error": err.Error()})
			} else {
				fmt.Fprintln(os.Stderr, err)
			}
			return err
		}
		return nil
	}

	return fang.Execute(
		ctx,
		root,
		fang.WithVersion(buildinfo.Version()),
		fang.WithCommit(buildinfo.Commit()),
		fang.WithNotifySignal(os.Interrupt, syscall.SIGTERM),
	)
}

func shouldBypassFang(args []string) bool {
	if requestedJSON(args) {
		return true
	}
	for i := 1; i < len(args); i++ {
		arg := args[i]
		if strings.HasPrefix(arg, "-") {
			continue
		}
		switch arg {
		case "mcp", "hook-check", "__internal":
			return true
		case "skill":
			// When invoked by a coding agent (non-TTY stdout), skip Fang completely.
			if !term.IsTerminal(int(os.Stdout.Fd())) {
				return true
			}
		}
		break
	}
	return false
}

func requestedJSON(args []string) bool {
	for i := 1; i < len(args); i++ {
		a := args[i]
		if a == "--json" || a == "--output=json" || a == "-o=json" {
			return true
		}
		if (a == "--output" || a == "-o") && i+1 < len(args) && strings.EqualFold(args[i+1], "json") {
			return true
		}
	}
	return false
}
