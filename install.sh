#!/usr/bin/env sh
set -eu

REPO="coreaiutils/mcp-gateway"
INSTALL_DIR="${MCPGW_INSTALL_DIR:-$HOME/.local/bin}"
VERSION="${MCPGW_VERSION:-latest}"
WITH_SKILL=0

for arg in "$@"; do
  case "$arg" in
    --with-skill) WITH_SKILL=1 ;;
    --dir=*) INSTALL_DIR="${arg#--dir=}" ;;
    --version=*) VERSION="${arg#--version=}" ;;
    -h|--help)
      cat <<'EOF'
Usage: install.sh [--dir=<path>] [--version=<vX.Y.Z|latest>] [--with-skill]

Installs the mcpgw static binary for Linux or macOS (amd64/arm64) and optionally
the agent skill to ~/.agents/skills/mcpgw.

Environment variables:
  MCPGW_INSTALL_DIR  Target directory for the mcpgw binary (default: ~/.local/bin)
  MCPGW_VERSION      Release tag to install, e.g. v0.1.0 (default: latest)
  MCPGW_SKILL_DIR    Target directory for --with-skill (default: ~/.agents/skills/mcpgw)
  GITHUB_TOKEN       Optional GitHub token for private or rate-limited downloads
EOF
      exit 0
      ;;
    *)
      echo "Unknown option: $arg" >&2
      exit 1
      ;;
  esac
done

RAW_OS="$(uname -s)"
case "$RAW_OS" in
  Linux) OS="linux" ;;
  Darwin) OS="darwin" ;;
  *)
    echo "Unsupported operating system: $RAW_OS (supported: Linux, macOS/Darwin)." >&2
    exit 1
    ;;
esac

RAW_ARCH="$(uname -m)"
case "$RAW_ARCH" in
  x86_64|amd64) ARCH="amd64" ;;
  aarch64|arm64) ARCH="arm64" ;;
  *)
    echo "Unsupported architecture: $RAW_ARCH (supported: amd64, arm64)." >&2
    exit 1
    ;;
esac

if ! command -v curl >/dev/null 2>&1; then
  echo "curl is required to install mcpgw." >&2
  exit 1
fi

fetch() {
  if [ -n "${GITHUB_TOKEN:-}" ]; then
    curl -fsSL -H "Authorization: Bearer $GITHUB_TOKEN" "$@"
  else
    curl -fsSL "$@"
  fi
}

if [ "$VERSION" = "latest" ]; then
  TAG="$(fetch "https://api.github.com/repos/$REPO/releases/latest" | sed -n 's/.*"tag_name"[[:space:]]*:[[:space:]]*"\([^"]*\)".*/\1/p' | head -n1)"
  if [ -z "$TAG" ]; then
    echo "Could not resolve latest release tag for $REPO (set MCPGW_VERSION or GITHUB_TOKEN)." >&2
    exit 1
  fi
else
  TAG="$VERSION"
fi

VER_NO_V="${TAG#v}"
ARCHIVE="mcpgw_${VER_NO_V}_${OS}_${ARCH}.tar.gz"
BASE_URL="https://github.com/$REPO/releases/download/$TAG"

WORKDIR="$(mktemp -d)"
trap 'rm -rf "$WORKDIR"' EXIT INT TERM

echo "Downloading mcpgw $TAG ($OS/$ARCH)..."
fetch "$BASE_URL/$ARCHIVE" -o "$WORKDIR/$ARCHIVE"
fetch "$BASE_URL/checksums.txt" -o "$WORKDIR/checksums.txt"

EXPECTED_LINE="$(awk -v f="$ARCHIVE" '{ sub(/\r$/, ""); if ($2 == f || $2 == "*" f) { print; exit } }' "$WORKDIR/checksums.txt")"
if [ -z "$EXPECTED_LINE" ]; then
  echo "Checksum entry for $ARCHIVE not found in checksums.txt." >&2
  exit 1
fi

if command -v sha256sum >/dev/null 2>&1; then
  (cd "$WORKDIR" && printf '%s\n' "$EXPECTED_LINE" | sha256sum -c - >/dev/null)
elif command -v shasum >/dev/null 2>&1; then
  (cd "$WORKDIR" && printf '%s\n' "$EXPECTED_LINE" | shasum -a 256 -c - >/dev/null)
else
  echo "Warning: neither sha256sum nor shasum found, skipping checksum verification." >&2
fi

tar -xzf "$WORKDIR/$ARCHIVE" -C "$WORKDIR"
mkdir -p "$INSTALL_DIR"
install -m 0755 "$WORKDIR/mcpgw" "$INSTALL_DIR/mcpgw"
echo "Installed mcpgw $TAG to $INSTALL_DIR/mcpgw"

if [ "$WITH_SKILL" -eq 1 ]; then
  SKILL_DIR="${MCPGW_SKILL_DIR:-$HOME/.agents/skills/mcpgw}"
  mkdir -p "$SKILL_DIR"
  if [ -f "$WORKDIR/skills/mcpgw/SKILL.md" ]; then
    cp "$WORKDIR/skills/mcpgw/SKILL.md" "$SKILL_DIR/SKILL.md"
  else
    fetch "https://raw.githubusercontent.com/$REPO/$TAG/skills/mcpgw/SKILL.md" -o "$SKILL_DIR/SKILL.md"
  fi
  echo "Installed agent skill to $SKILL_DIR/SKILL.md"
fi

case ":$PATH:" in
  *":$INSTALL_DIR:"*) ;;
  *) echo "Add $INSTALL_DIR to your PATH to run 'mcpgw' directly." ;;
esac
