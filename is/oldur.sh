#!/usr/bin/env bash
# Spark kapsayıcısında komut satırında verilen deseni taşıyan süreçleri kill -9 ile öldürür
# (Z7/Z11 deneyleri: "iş yazarken makine çöktü"). Kapsayıcıda pkill olmadığı için /proc taranır.
#   docker compose exec -T spark bash is/oldur.sh delta_deney.py yaz
desen="$*"
for d in /proc/[0-9]*; do
  pid=${d#/proc/}
  [ "$pid" = "$$" ] && continue
  komut=$(tr '\0' ' ' < "$d/cmdline" 2>/dev/null) || continue
  hepsi=1
  for parca in "$@"; do case "$komut" in *"$parca"*) ;; *) hepsi=0;; esac; done
  case "$komut" in *oldur.sh*) hepsi=0;; esac
  if [ "$hepsi" = 1 ]; then
    echo "$(date -u +%FT%TZ) kill -9 $pid: ${komut:0:120}"
    kill -9 "$pid" 2>/dev/null
  fi
done
