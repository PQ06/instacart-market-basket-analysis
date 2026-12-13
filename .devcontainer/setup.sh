#!/usr/bin/env bash
set -euo pipefail

python3 -m pip install --no-cache-dir -r requirements.txt -r deploy/dashboard/requirements/api.txt ruff pytest

if ! command -v tmux >/dev/null 2>&1 && command -v apt-get >/dev/null 2>&1; then
  sudo apt-get update -qq
  sudo apt-get install -y -qq tmux
fi
