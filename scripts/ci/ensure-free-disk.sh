#!/usr/bin/env bash
# Make sure that a GitHub runner has enough free disk for this job:
#   ensure-free-disk.sh GIGABYTES [languages]
# Deleting preinstalled SDKs takes one to four minutes, because they consist of
# hundreds of thousands of small files. Today's runners have 86 GB free from the
# start, more than any job here uses, so delete only on a runner that has less.
# "languages" also gives up the preinstalled language toolchains; only a job that
# uses nothing but rustup's Rust, its own Bun and the system python3 may ask for it.
set -euo pipefail

needed=${1:?usage: ensure-free-disk.sh GIGABYTES [languages]}
free_gb() { df --output=avail --block-size=1G / | tail -n 1 | tr -d ' '; }

df -h /
if (($(free_gb) < needed)); then
  echo "less than $needed GB are free, so the preinstalled SDKs have to go"
  sudo rm -rf /usr/share/dotnet /usr/local/lib/android /opt/ghc /opt/hostedtoolcache/CodeQL
  if [[ "${2:-}" == languages ]]; then
    sudo rm -rf /opt/hostedtoolcache /usr/local/.ghcup /usr/local/share/boost /usr/share/swift \
      /usr/local/share/powershell /usr/local/share/chromium /opt/microsoft /opt/google \
      /usr/local/lib/node_modules /usr/lib/jvm /usr/share/miniconda /usr/local/julia* /opt/az \
      /usr/local/share/vcpkg
    sudo docker image prune --all --force >/dev/null
  fi
  df -h /
  if (($(free_gb) < needed)); then
    echo "::warning::only $(free_gb) GB are free on this runner; $needed GB were asked for"
  fi
fi
