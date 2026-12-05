package main

import (
	"context"
	"os"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/cli"
)

func main() {
	if err := cli.Execute(context.Background(), os.Args); err != nil {
		os.Exit(1)
	}
}
