#!/usr/bin/env bash
(
  set -eu
  # Смена режима не должна добавлять права прежним пользователям Oracle.
  if [[ "$READ_SERVER" == "$WRITE_SERVER" ]]; then
    if [[ "$LAB_SHARED" == "$LAB_READER" || "$LAB_SHARED" == "$LAB_WRITER" ]]; then
      echo 'Для общего сервера задайте отдельного пользователя LAB_SHARED' >&2
      exit 1
    fi
    LAB_READER=$LAB_SHARED
    LAB_WRITER=$LAB_SHARED
    READ_PASS=$SHARED_PASS
    WRITE_PASS=$SHARED_PASS
  elif [[ "$LAB_READER" == "$LAB_WRITER" ]]; then
    echo 'Для раздельных серверов нужны разные LAB_READER и LAB_WRITER' >&2
    exit 1
  fi
  for name in "$LAB_PDB" "$LAB_OWNER" "$LAB_READER" "$LAB_WRITER"; do
    [[ "$name" =~ ^[A-Z][A-Z0-9_]{0,29}$ ]] || exit 1
  done
  for name in "$LAB_READER" "$LAB_WRITER"; do
    case "$name" in
      "$LAB_OWNER"|R10_CRM|R10_BILLING|CRM_READER|CRM_WRITER|BILLING_READER|BILLING_WRITER)
        echo 'Пользователь SQL-тестов совпадает с владельцем схемы или пользователем проекта' >&2
        exit 1 ;;
    esac
  done
  scripts=$(dirname "${BASH_SOURCE[0]}")
  sqlplus -s -L / as sysdba @"$scripts/lab.sql.in" \
    "$LAB_PDB" "$LAB_OWNER" "$LAB_READER" "$LAB_WRITER" "$READ_PASS" "$WRITE_PASS"
  sqlplus -s -L / as sysdba @"$scripts/projects.sql.in" "$LAB_PDB"
)
