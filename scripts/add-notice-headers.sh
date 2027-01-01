#!/usr/bin/env bash
# Add the Swytch AGPL header to unlicensed Go sources and the NOTICE.md
# pointer to existing AGPL blocks. Leave generated files and other licenses alone.
set -euo pipefail

cd "$(git rev-parse --show-toplevel)"

POINTER=' *
 * Additional permissions under GNU AGPL version 3 section 7 apply to
 * this file. See the NOTICE.md file distributed with this source code
 * for the current set of additional permissions.'

HEADER="/*
 * Copyright 2026 Swytch Labs BV
 *
 * This file is part of Swytch.
 *
 * Swytch is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Affero General Public License as
 * published by the Free Software Foundation, either version 3 of
 * the License, or (at your option) any later version.
 *
 * Swytch is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
 * GNU Affero General Public License for more details.
 *
 * You should have received a copy of the GNU Affero General Public License
 * along with Swytch. If not, see <https://www.gnu.org/licenses/>.
$POINTER
 */"

updated=0
while IFS= read -r -d '' f; do
  case "$f" in
    *.pb.go) continue ;; # generated code; headers would be lost on regen
  esac
  # License text or filenames in the program body are not file headers.
  preamble=$(awk '/^package[[:space:]]/ { exit } { print }' "$f")
  case "$preamble" in
    *'// Code generated '*'DO NOT EDIT.'*|*'NOTICE.md'*) continue ;;
    *'GNU Affero General Public License'*) header='' ;;
    *Copyright*|*SPDX-License-Identifier:*|*'Licensed under '*|*'MIT License'*) continue ;;
    *) header=$HEADER ;;
  esac

  tmp="$(mktemp "$f.XXXXXX")"
  HEADER="$header" POINTER="$POINTER" awk '
    # Keep build constraints first and package documentation next to package.
    !done && ENVIRON["HEADER"] != "" {
      if (/^\/\/(go:build| \+build)[[:space:]]/ || /^[[:space:]]*$/) { print; next }
      print ENVIRON["HEADER"] "\n"
      done = 1
    }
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
done < <(git ls-files -coz --exclude-standard '*.go')

echo "done: $updated file(s) updated"
