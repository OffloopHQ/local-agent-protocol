package cli

import (
	"fmt"
	"io"
	"os"
	"strings"

	"charm.land/glamour/v2"
	"charm.land/lipgloss/v2"
	"charm.land/lipgloss/v2/table"
	"github.com/charmbracelet/colorprofile"
	"golang.org/x/term"
)

type terminalUI struct {
	writer *colorprofile.Writer
	isTTY  bool
	color  bool
	width  int

	title   lipgloss.Style
	section lipgloss.Style
	label   lipgloss.Style
	muted   lipgloss.Style
	ok      lipgloss.Style
	warn    lipgloss.Style
	fail    lipgloss.Style
}

func newTerminalUI(w io.Writer) *terminalUI {
	env := os.Environ()
	pw := colorprofile.NewWriter(w, env)
	isTTY := false
	width := 100
	if f, ok := w.(*os.File); ok && term.IsTerminal(int(f.Fd())) {
		isTTY = true
		if tw, _, err := term.GetSize(int(f.Fd())); err == nil && tw > 0 {
			width = tw
		}
	}
	color := isTTY && os.Getenv("NO_COLOR") == "" && os.Getenv("TERM") != "dumb" && pw.Profile != colorprofile.NoTTY

	return &terminalUI{
		writer:  pw,
		isTTY:   isTTY,
		color:   color,
		width:   width,
		title:   lipgloss.NewStyle().Bold(true).Foreground(lipgloss.Color("6")),
		section: lipgloss.NewStyle().Bold(true).Foreground(lipgloss.Color("4")),
		label:   lipgloss.NewStyle().Foreground(lipgloss.Color("8")),
		muted:   lipgloss.NewStyle().Faint(true),
		ok:      lipgloss.NewStyle().Foreground(lipgloss.Color("2")).Bold(true),
		warn:    lipgloss.NewStyle().Foreground(lipgloss.Color("3")).Bold(true),
		fail:    lipgloss.NewStyle().Foreground(lipgloss.Color("1")).Bold(true),
	}
}

func isInteractiveTTY() bool {
	return term.IsTerminal(int(os.Stdin.Fd())) && term.IsTerminal(int(os.Stdout.Fd()))
}

func (u *terminalUI) style(s lipgloss.Style, text string) string {
	if !u.color {
		return text
	}
	return s.Render(text)
}

func (u *terminalUI) line(text string) {
	_, _ = fmt.Fprintln(u.writer, text)
}

func (u *terminalUI) linef(format string, args ...any) {
	_, _ = fmt.Fprintf(u.writer, format+"\n", args...)
}

func (u *terminalUI) statusBadge(status string) string {
	switch strings.ToLower(strings.TrimSpace(status)) {
	case "running", "idle", "installed", "completed", "ok", "true":
		return u.style(u.ok, status)
	case "blocked", "starting", "pending", "claimed", "in_progress":
		return u.style(u.warn, status)
	case "crashed", "failed", "missing", "error":
		return u.style(u.fail, status)
	default:
		return u.style(u.muted, status)
	}
}

func (u *terminalUI) renderTable(headers []string, rows [][]string) {
	if !u.color {
		// Plain tab-separated aligned columns when piped or NO_COLOR=1.
		t := table.New().
			Headers(headers...).
			Rows(rows...).
			Border(lipgloss.HiddenBorder()).
			StyleFunc(func(_, _ int) lipgloss.Style {
				return lipgloss.NewStyle().PaddingRight(2)
			})
		u.line(t.String())
		return
	}

	headerStyle := lipgloss.NewStyle().Bold(true).Foreground(lipgloss.Color("6")).Padding(0, 1)
	cellStyle := lipgloss.NewStyle().Padding(0, 1)
	t := table.New().
		Headers(headers...).
		Rows(rows...).
		Border(lipgloss.RoundedBorder()).
		BorderStyle(lipgloss.NewStyle().Foreground(lipgloss.Color("8"))).
		StyleFunc(func(row, _ int) lipgloss.Style {
			if row == table.HeaderRow {
				return headerStyle
			}
			return cellStyle
		})
	u.line(t.String())
}

// renderMarkdown uses Charm Glamour when writing to an interactive color TTY,
// and emits pure raw Markdown when piped (e.g. consumed by coding agents).
func (u *terminalUI) renderMarkdown(md string) {
	if !u.color {
		_, _ = io.WriteString(os.Stdout, md)
		if !strings.HasSuffix(md, "\n") {
			_, _ = io.WriteString(os.Stdout, "\n")
		}
		return
	}
	wrap := u.width - 2
	if wrap > 100 {
		wrap = 100
	}
	if wrap < 48 {
		wrap = 48
	}
	r, err := glamour.NewTermRenderer(
		glamour.WithStandardStyle("dark"),
		glamour.WithEnvironmentConfig(),
		glamour.WithWordWrap(wrap),
	)
	if err != nil {
		_, _ = io.WriteString(os.Stdout, md)
		return
	}
	out, err := r.Render(md)
	if err != nil {
		_, _ = io.WriteString(os.Stdout, md)
		return
	}
	_, _ = io.WriteString(u.writer, out)
}
