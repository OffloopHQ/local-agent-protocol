package mcpserver

import (
	"fmt"
	"strings"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/validate"
)

func validateFormat(raw string) (*mcp.CallToolResult, any, error, bool) {
	if _, err := validate.ValidateOutputFormat(raw); err != nil {
		res, out, terr := toolError(err.Error(), false, "Pass format='markdown' or format='json'.")
		return res, out, terr, false
	}
	return nil, nil, nil, true
}

func validateDriver(field, raw string, required bool) (*mcp.CallToolResult, any, error, bool) {
	v := strings.TrimSpace(raw)
	if v == "" {
		if required {
			res, out, err := toolError(
				fmt.Sprintf("%s is required", field),
				false,
				"Specify driver: 'codex', 'claude-code', 'opencode', 'antigravity', 'acp-generic', or 'mock'.",
			)
			return res, out, err, false
		}
		return nil, nil, nil, true
	}
	if _, err := validate.ValidateDriverSlug(v); err != nil {
		res, out, terr := toolError(
			strings.Replace(err.Error(), "driver", field, 1),
			false,
			"Pass a valid lowercase driver slug such as 'codex', 'claude-code', 'opencode', 'antigravity', or 'mock'.",
		)
		return res, out, terr, false
	}
	return nil, nil, nil, true
}

func validateSessionSelector(field, raw string, required bool) (*mcp.CallToolResult, any, error, bool) {
	v := strings.TrimSpace(raw)
	if v == "" {
		if required {
			res, out, err := toolError(
				fmt.Sprintf("%s is required", field),
				false,
				"Call agents_list first to obtain a valid sessionUri.",
			)
			return res, out, err, false
		}
		return nil, nil, nil, true
	}
	if _, err := validate.ValidateSessionSelector(v); err != nil {
		res, out, terr := toolError(
			err.Error(),
			false,
			"Pass a canonical lap://<driver>/<id> URI or a bare session ID prefix/suffix without '/'.",
		)
		return res, out, terr, false
	}
	return nil, nil, nil, true
}

func validateNonNegInt(field string, v int) (*mcp.CallToolResult, any, error, bool) {
	if _, err := validate.ValidateNonNegativeInt(field, v); err != nil {
		res, out, terr := toolError(
			err.Error(),
			false,
			fmt.Sprintf("Pass a non-negative integer for %s.", field),
		)
		return res, out, terr, false
	}
	return nil, nil, nil, true
}

func validateCursor(raw string) (*mcp.CallToolResult, any, error, bool) {
	if _, err := validate.ValidateCursorAndOffset(0, raw); err != nil {
		res, out, terr := toolError(
			err.Error(),
			false,
			"Pass the exact nextCursor returned by a previous call, or omit cursor.",
		)
		return res, out, terr, false
	}
	return nil, nil, nil, true
}

func validateEnum(field, raw string, allowed []string, nextStep string) (*mcp.CallToolResult, any, error, bool) {
	v := strings.ToLower(strings.TrimSpace(raw))
	if v == "" {
		return nil, nil, nil, true
	}
	for _, a := range allowed {
		if v == a {
			return nil, nil, nil, true
		}
	}
	res, out, err := toolError(
		fmt.Sprintf("invalid %s %q (expected %s)", field, raw, strings.Join(allowed, "|")),
		false,
		nextStep,
	)
	return res, out, err, false
}
