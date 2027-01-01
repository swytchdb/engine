#!/usr/bin/env bash
# Adds a pointer to NOTICE.md to the license header of every Go source file
# that carries the AGPL header. Idempotent: files already referencing
# NOTICE.md are left alone. Generated files (*.pb.go) are skipped.
set -euo pipefail

cd "$(git rev-parse --show-toplevel)"

POINTER=' *
 * Additional permissions under GNU AGPL version 3 section 7 apply to
 * this file. See the NOTICE.md file distributed with this source code
 * for the current set of additional permissions.'

updated=0
while IFS= read -r f; do
  case "$f" in
    *.pb.go) continue ;; # generated code; headers would be lost on regen
  esac
  if ! grep -q 'GNU Affero General Public License' "$f"; then
    echo "skip (no AGPL header): $f" >&2
    continue
  fi
  if grep -q 'NOTICE\.md' "$f"; then
    continue # already has the pointer
  fi
  tmp="$(mktemp "$f.XXXXXX")"
  POINTER="$POINTER" awk '
    /^\/\*/ { block = 1 }
    block && /GNU Affero General Public License/ { license = 1 }
    block && /\*\// {
      if (license && !done && /^ \*\/$/) { print ENVIRON["POINTER"]; done = 1 }
      block = license = 0
    }
    { print }
  ' "$f" >"$tmp"
  if ! grep -q 'NOTICE\.md' "$tmp"; then
    rm -f "$tmp"
    echo "skip (unsupported header): $f" >&2
    continue
  fi
  chmod --reference="$f" "$tmp"
  mv "$tmp" "$f"
  updated=$((updated + 1))
  echo "updated: $f"
done < <(git ls-files -co --exclude-standard '*.go')

echo "done: $updated file(s) updated"
