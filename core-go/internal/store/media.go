package store

import (
	"context"
	"encoding/json"
	"fmt"
	"io/fs"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

// MaxInlineImageBytes caps inline MCP image reads to 2 MB per file.
const MaxInlineImageBytes int64 = 2 * 1024 * 1024

// SessionMediaItem describes an image or markdown artifact associated with a session.
type SessionMediaItem struct {
	Name        string `json:"name"`
	Kind        string `json:"kind"` // "image" | "artifact"
	MIMEType    string `json:"mimeType"`
	Path        string `json:"path"`
	SizeBytes   int64  `json:"sizeBytes"`
	ResourceURI string `json:"resourceUri"`
}

// DiscoverSessionMedia discovers safe, non-symlink images and markdown artifacts
// belonging to a session (Antigravity brain dirs + image paths in files_touched).
func DiscoverSessionMedia(_ context.Context, sess *Session, events []TranscriptEvent) []SessionMediaItem {
	if sess == nil {
		return []SessionMediaItem{}
	}

	seenPaths := map[string]struct{}{}
	usedNames := map[string]int{}
	var items []SessionMediaItem

	addFile := func(p, kind, mimeType string) {
		clean := filepath.Clean(p)
		if _, exists := seenPaths[clean]; exists {
			return
		}
		// Never follow symlinks; verify regular file.
		lfi, err := os.Lstat(clean)
		if err != nil || lfi.Mode()&os.ModeSymlink != 0 || !lfi.Mode().IsRegular() {
			return
		}
		base := filepath.Base(clean)
		if strings.HasPrefix(base, ".") || isSensitiveFilename(base) {
			return
		}
		seenPaths[clean] = struct{}{}

		name := base
		if cnt := usedNames[name]; cnt > 0 {
			ext := filepath.Ext(base)
			stem := strings.TrimSuffix(base, ext)
			name = fmt.Sprintf("%s_%d%s", stem, cnt+1, ext)
		}
		usedNames[base]++

		items = append(items, SessionMediaItem{
			Name:        name,
			Kind:        kind,
			MIMEType:    mimeType,
			Path:        clean,
			SizeBytes:   lfi.Size(),
			ResourceURI: strings.TrimRight(sess.SessionURI, "/") + "/media/" + url.PathEscape(name),
		})
	}

	// 1. Antigravity conversation directory artifacts & images.
	if convDir := antigravityConvDir(sess); convDir != "" {
		// .user_uploaded/*
		uploadedDir := filepath.Join(convDir, ".user_uploaded")
		if entries, err := os.ReadDir(uploadedDir); err == nil {
			for _, e := range entries {
				if e.IsDir() || strings.HasPrefix(e.Name(), ".") {
					continue
				}
				full := filepath.Join(uploadedDir, e.Name())
				if mime, ok := imageMIMEType(full); ok {
					addFile(full, "image", mime)
				} else if strings.EqualFold(filepath.Ext(e.Name()), ".md") {
					addFile(full, "artifact", "text/markdown")
				}
			}
		}

		// browser_evidence/**/*.{png,jpg,jpeg,webp,gif}
		evidenceDir := filepath.Join(convDir, "browser_evidence")
		if fi, err := os.Lstat(evidenceDir); err == nil && fi.IsDir() && fi.Mode()&os.ModeSymlink == 0 {
			_ = filepath.WalkDir(evidenceDir, func(p string, d fs.DirEntry, walkErr error) error {
				if walkErr != nil {
					return nil
				}
				if d.Type()&os.ModeSymlink != 0 {
					if d.IsDir() {
						return filepath.SkipDir
					}
					return nil
				}
				if d.IsDir() {
					if p != evidenceDir && strings.HasPrefix(d.Name(), ".") {
						return filepath.SkipDir
					}
					return nil
				}
				if strings.HasPrefix(d.Name(), ".") {
					return nil
				}
				if mime, ok := imageMIMEType(p); ok {
					addFile(p, "image", mime)
				}
				return nil
			})
		}

		// Top-level <convDir>/*.md artifacts (ignoring dotfiles/credentials/symlinks)
		if entries, err := os.ReadDir(convDir); err == nil {
			for _, e := range entries {
				if e.IsDir() || strings.HasPrefix(e.Name(), ".") {
					continue
				}
				if strings.EqualFold(filepath.Ext(e.Name()), ".md") {
					addFile(filepath.Join(convDir, e.Name()), "artifact", "text/markdown")
				}
			}
		}
	}

	// 2. Any session: existing image paths referenced in files_touched.
	for _, ev := range events {
		if ev.FilesTouched == "" || ev.FilesTouched == "[]" {
			continue
		}
		var fsList []string
		if json.Unmarshal([]byte(ev.FilesTouched), &fsList) != nil {
			continue
		}
		for _, f := range fsList {
			if f == "" {
				continue
			}
			if mime, ok := imageMIMEType(f); ok {
				candidate := f
				if !filepath.IsAbs(candidate) && sess.Cwd != "" {
					candidate = filepath.Join(sess.Cwd, candidate)
				}
				addFile(candidate, "image", mime)
			}
		}
	}

	// Sort deterministically: images first, then artifacts, then by name.
	sort.Slice(items, func(i, j int) bool {
		if items[i].Kind != items[j].Kind {
			return items[i].Kind == "image"
		}
		return items[i].Name < items[j].Name
	})

	if items == nil {
		items = []SessionMediaItem{}
	}
	return items
}

// ReadMediaBytes reads a media item's bytes if it is within maxBytes (defaults to MaxInlineImageBytes).
func ReadMediaBytes(item SessionMediaItem, maxBytes int64) ([]byte, error) {
	if maxBytes <= 0 {
		maxBytes = MaxInlineImageBytes
	}
	lfi, err := os.Lstat(item.Path)
	if err != nil {
		return nil, err
	}
	if lfi.Mode()&os.ModeSymlink != 0 || !lfi.Mode().IsRegular() {
		return nil, fmt.Errorf("media %q is not a regular file", item.Name)
	}
	if lfi.Size() > maxBytes {
		return nil, fmt.Errorf("media %q size (%d bytes) exceeds inline cap (%d bytes)", item.Name, lfi.Size(), maxBytes)
	}
	return os.ReadFile(item.Path)
}

func antigravityConvDir(sess *Session) string {
	if sess.CapabilitiesJSON != "" && sess.CapabilitiesJSON != "{}" {
		var caps map[string]any
		if json.Unmarshal([]byte(sess.CapabilitiesJSON), &caps) == nil {
			if tp := capString(caps, "transcriptPath"); tp != "" {
				// Expected: <convDir>/.system_generated/logs/transcript.jsonl
				clean := filepath.Clean(tp)
				logsDir := filepath.Dir(clean)
				sysDir := filepath.Dir(logsDir)
				if filepath.Base(logsDir) == "logs" && filepath.Base(sysDir) == ".system_generated" {
					return filepath.Dir(sysDir)
				}
				// Fallback if transcriptPath is directly inside a convDir
				return filepath.Dir(clean)
			}
		}
	}
	return ""
}

func imageMIMEType(p string) (string, bool) {
	switch strings.ToLower(filepath.Ext(p)) {
	case ".png":
		return "image/png", true
	case ".jpg", ".jpeg":
		return "image/jpeg", true
	case ".webp":
		return "image/webp", true
	case ".gif":
		return "image/gif", true
	default:
		return "", false
	}
}

func isSensitiveFilename(name string) bool {
	lower := strings.ToLower(name)
	for _, tok := range []string{"secret", "credential", "oauth", "token", "private_key", "id_rsa", ".env", ".key", ".pem"} {
		if strings.Contains(lower, tok) {
			return true
		}
	}
	return false
}
