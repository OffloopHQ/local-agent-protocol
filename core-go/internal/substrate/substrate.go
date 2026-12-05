package substrate

import (
	"os"
	"os/exec"
	"strings"
)

// Info describes the active or installed terminal multiplexer substrate.
type Info struct {
	Active    string   `json:"active"`
	BlockID   string   `json:"blockId,omitempty"`
	Available []string `json:"available"`
}

// Detect inspects environment variables and PATH for Rex, cmux, and tmux.
func Detect() Info {
	info := Info{Active: "none"}
	if _, err := exec.LookPath("rex"); err == nil {
		info.Available = append(info.Available, "rex")
	} else if _, err := os.Stat("/Applications/Rex.app"); err == nil {
		info.Available = append(info.Available, "rex-app")
	}
	if _, err := exec.LookPath("cmux"); err == nil {
		info.Available = append(info.Available, "cmux")
	}
	if _, err := exec.LookPath("tmux"); err == nil {
		info.Available = append(info.Available, "tmux")
	}

	switch {
	case strings.TrimSpace(os.Getenv("REX_SERVER")) != "" || strings.TrimSpace(os.Getenv("REX_BLOCK")) != "":
		info.Active = "rex"
		info.BlockID = strings.TrimSpace(os.Getenv("REX_BLOCK"))
	case strings.TrimSpace(os.Getenv("CMUX_SOCKET")) != "":
		info.Active = "cmux"
	case strings.TrimSpace(os.Getenv("TMUX")) != "":
		info.Active = "tmux"
		info.BlockID = strings.TrimSpace(os.Getenv("TMUX_PANE"))
	}
	return info
}
