#!/bin/sh
# Installs the pinned Blood compiler into ~/.blood. The installer checks the archive's SHA-256.
# "latest" isn't used: its lookup is refused in Claude's cloud containers, and versions break code.
set -eu
VERSION=0.0.19
if "$HOME/.blood/bin/blood" --version 2>/dev/null | grep -q "^blood $VERSION "; then
    echo "Blood $VERSION is installed"
else
    tmp=$(mktemp -d)
    trap 'rm -rf "$tmp"' EXIT
    curl -fsS --retry 3 -o "$tmp/install.sh" "https://blood-lang.org/install.sh"
    sh "$tmp/install.sh" --version "$VERSION"
fi
echo 'Run: export PATH="$HOME/.blood/bin:$PATH"'
