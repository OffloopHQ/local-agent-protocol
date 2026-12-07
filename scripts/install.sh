#!/bin/sh
set -eu

repo="${LAP_REPO:-OffloopHQ/local-agent-protocol}"
install_dir="${LAP_INSTALL_DIR:-${HOME}/.local/bin}"
progress_enabled=0

if [ -t 2 ] && [ "${LAP_NO_PROGRESS:-}" != "1" ] && [ "${TERM:-}" != "dumb" ] && [ -z "${CI:-}" ]; then
  progress_enabled=1
fi

fail() {
  printf 'agents installer: %s\n' "$*" >&2
  exit 1
}

step() {
  if [ "$progress_enabled" = "1" ]; then
    printf '  ✓ %s\n' "$*" >&2
  else
    printf 'agents installer: %s\n' "$*" >&2
  fi
}

for cmd in awk curl grep sed tar install mktemp; do
  command -v "$cmd" >/dev/null 2>&1 || fail "required command not found: ${cmd}"
done

sha256_file() {
  if command -v sha256sum >/dev/null 2>&1; then
    sha256sum "$1" | awk '{ print $1 }'
  elif command -v shasum >/dev/null 2>&1; then
    shasum -a 256 "$1" | awk '{ print $1 }'
  elif command -v openssl >/dev/null 2>&1; then
    openssl dgst -sha256 "$1" | awk '{ print $NF }'
  else
    fail "no sha256 tool found (need sha256sum, shasum, or openssl)"
  fi
}

single_quote() {
  printf "'"
  printf '%s' "$1" | sed "s/'/'\\\\''/g"
  printf "'"
}

profile_path() {
  shell_name="$(basename "${SHELL:-}")"
  case "$shell_name" in
    zsh) printf '%s\n' "${ZDOTDIR:-${HOME}}/.zshrc" ;;
    bash) printf '%s\n' "${HOME}/.bashrc" ;;
    fish) printf '%s\n' "${HOME}/.config/fish/conf.d/agents.fish" ;;
    *) return 1 ;;
  esac
}

write_profile_block() {
  profile="$1"
  bin_dir="$2"
  shell_name="$(basename "${SHELL:-}")"
  quoted_bin_dir="$(single_quote "$bin_dir")"
  block_file="${tmp_dir}/agents-profile-block"
  updated_profile="${tmp_dir}/agents-profile"

  case "$shell_name" in
    fish)
      {
        printf '# >>> agents initialize >>>\n'
        printf 'set -l agents_bin_dir %s\n' "$quoted_bin_dir"
        printf 'if not contains -- $agents_bin_dir $PATH\n'
        printf '    fish_add_path -g $agents_bin_dir\n'
        printf 'end\n'
        printf '# <<< agents initialize <<<\n'
      } >"$block_file"
      ;;
    *)
      {
        printf '# >>> agents initialize >>>\n'
        printf 'agents_bin_dir=%s\n' "$quoted_bin_dir"
        printf 'case ":$PATH:" in\n'
        printf '  *":$agents_bin_dir:"*) ;;\n'
        printf '  *) export PATH="$agents_bin_dir:$PATH" ;;\n'
        printf 'esac\n'
        printf '# <<< agents initialize <<<\n'
      } >"$block_file"
      ;;
  esac

  mkdir -p "$(dirname "$profile")"
  if [ -f "$profile" ] && grep -q '^# >>> agents initialize >>>$' "$profile"; then
    awk -v block="$block_file" '
      BEGIN { skip = 0 }
      /^# >>> agents initialize >>>$/ {
        while ((getline line < block) > 0) print line
        close(block)
        skip = 1
        next
      }
      /^# <<< agents initialize <<<$/{ skip = 0; next }
      skip == 0 { print }
    ' "$profile" >"$updated_profile"
  else
    if [ -f "$profile" ]; then
      cat "$profile" >"$updated_profile"
      printf '\n' >>"$updated_profile"
    fi
    cat "$block_file" >>"$updated_profile"
  fi
  mv -f "$updated_profile" "$profile"
}

case "$(uname -s)" in
  Darwin) os="darwin" ;;
  Linux) os="linux" ;;
  *) fail "unsupported operating system: $(uname -s)" ;;
esac

case "$(uname -m)" in
  x86_64|amd64) arch="amd64" ;;
  arm64|aarch64) arch="arm64" ;;
  *) fail "unsupported architecture: $(uname -m)" ;;
esac

step "Detected ${os}/${arch}"

tmp_dir="$(mktemp -d)"
trap 'rm -rf "$tmp_dir"' EXIT HUP INT TERM

archive="agents_${os}_${arch}.tar.gz"
version="${LAP_VERSION:-}"
token="${GITHUB_TOKEN:-${GH_TOKEN:-}}"

download_from_base() {
  base="$1"
  file="$2"
  dest="$3"
  url="${base%/}/${file}"
  if [ -n "$token" ]; then
    curl -fsSL -H "Authorization: Bearer ${token}" "$url" -o "$dest"
  else
    curl -fsSL "$url" -o "$dest"
  fi
}

if [ -n "${LAP_RELEASE_BASE_URL:-}" ]; then
  [ -n "$version" ] || version="local"
  step "Downloading from ${LAP_RELEASE_BASE_URL}"
  download_from_base "$LAP_RELEASE_BASE_URL" "checksums.txt" "${tmp_dir}/checksums.txt"
  download_from_base "$LAP_RELEASE_BASE_URL" "$archive" "${tmp_dir}/${archive}"
else
  if [ -z "$version" ]; then
    # Resolve latest stable release via GitHub redirect first (avoids API rate limits)
    latest_url="$(curl -fsSLI -o /dev/null -w '%{url_effective}' "https://github.com/${repo}/releases/latest" 2>/dev/null || true)"
    case "$latest_url" in
      */releases/tag/*)
        version="${latest_url##*/releases/tag/}"
        ;;
    esac
    if [ -z "$version" ]; then
      if [ -n "$token" ]; then
        version="$(curl -fsSL -H "Authorization: Bearer ${token}" "https://api.github.com/repos/${repo}/releases/latest" 2>/dev/null | sed -n 's/.*"tag_name"[[:space:]]*:[[:space:]]*"\([^"]*\)".*/\1/p' | head -n 1 || true)"
        if [ -z "$version" ]; then
          version="$(curl -fsSL -H "Authorization: Bearer ${token}" "https://api.github.com/repos/${repo}/releases?per_page=1" 2>/dev/null | sed -n 's/.*"tag_name"[[:space:]]*:[[:space:]]*"\([^"]*\)".*/\1/p' | head -n 1 || true)"
        fi
      else
        version="$(curl -fsSL "https://api.github.com/repos/${repo}/releases/latest" 2>/dev/null | sed -n 's/.*"tag_name"[[:space:]]*:[[:space:]]*"\([^"]*\)".*/\1/p' | head -n 1 || true)"
        if [ -z "$version" ]; then
          version="$(curl -fsSL "https://api.github.com/repos/${repo}/releases?per_page=1" 2>/dev/null | sed -n 's/.*"tag_name"[[:space:]]*:[[:space:]]*"\([^"]*\)".*/\1/p' | head -n 1 || true)"
        fi
      fi
    fi
    if [ -z "$version" ] && command -v gh >/dev/null 2>&1 && gh auth status >/dev/null 2>&1; then
      version="$(gh release view --repo "$repo" --json tagName --jq .tagName 2>/dev/null || true)"
      if [ -z "$version" ]; then
        version="$(gh release list --repo "$repo" --limit 1 --json tagName --jq '.[0].tagName' 2>/dev/null || true)"
      fi
    fi
  fi
  [ -n "$version" ] || fail "could not resolve latest release tag for ${repo} (set LAP_VERSION=v0.1.0 explicitly)"
  step "Resolved agents ${version}"

  base_url="https://github.com/${repo}/releases/download/${version}"
  if ! (download_from_base "$base_url" "checksums.txt" "${tmp_dir}/checksums.txt" && download_from_base "$base_url" "$archive" "${tmp_dir}/${archive}"); then
    if command -v gh >/dev/null 2>&1 && gh auth status >/dev/null 2>&1; then
      gh release download "$version" --repo "$repo" --pattern "checksums.txt" --pattern "$archive" --dir "$tmp_dir"
    else
      fail "failed to download ${archive} from ${base_url}"
    fi
  fi
fi

expected_sha="$(awk -v a="$archive" '$2 == a { print $1 }' "${tmp_dir}/checksums.txt")"
[ -n "$expected_sha" ] || fail "checksums.txt does not contain ${archive}"
actual_sha="$(sha256_file "${tmp_dir}/${archive}")"
[ "$actual_sha" = "$expected_sha" ] || fail "SHA-256 verification failed for ${archive}"
step "Verified SHA-256 checksum"

mkdir -p "${tmp_dir}/extract"
tar -xzf "${tmp_dir}/${archive}" -C "${tmp_dir}/extract"
[ -f "${tmp_dir}/extract/agents" ] || fail "archive does not contain agents binary"

mkdir -p "$install_dir"
install -m 0755 "${tmp_dir}/extract/agents" "${install_dir}/.agents.new"
mv -f "${install_dir}/.agents.new" "${install_dir}/agents"
"${install_dir}/agents" skill install --if-present || true
"${install_dir}/agents" setup --if-present --no-skill || true
step "Installed agents (${version}) to ${install_dir}/agents"

case ":${PATH}:" in
  *:"${install_dir}":*) ;;
  *)
    if [ "${LAP_NO_MODIFY_PATH:-}" != "1" ] && profile="$(profile_path)"; then
      write_profile_block "$profile" "$install_dir"
      step "Updated ${profile} so new terminals can run agents"
    fi
    ;;
esac

if [ "${LAP_SETUP:-0}" = "1" ]; then
  "${install_dir}/agents" setup --skill
fi
