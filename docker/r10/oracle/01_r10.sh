#!/usr/bin/env bash
(
  set -eu
  [[ "$LAB_PDB" =~ ^[A-Z][A-Z0-9_]{0,29}$ ]] || exit 1
  sqlplus -s -L / as sysdba @"$(dirname "${BASH_SOURCE[0]}")/r10.sql.in" "$LAB_PDB"
)
