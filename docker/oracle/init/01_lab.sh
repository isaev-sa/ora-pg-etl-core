#!/usr/bin/env bash
(
  set -eu
  for name in "$LAB_PDB" "$LAB_OWNER" "$LAB_READER" "$LAB_WRITER"; do
    [[ "$name" =~ ^[A-Z][A-Z0-9_]{0,29}$ ]] || exit 1
  done
  sqlplus -s -L / as sysdba @"$(dirname "${BASH_SOURCE[0]}")/lab.sql.in" \
    "$LAB_PDB" "$LAB_OWNER" "$LAB_READER" "$LAB_WRITER" "$READ_PASS" "$WRITE_PASS"
)
