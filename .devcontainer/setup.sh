#!/usr/bin/env bash
set -euo pipefail

python3 -m pip install --no-cache-dir -r requirements.txt -r deploy/dashboard/requirements/api.txt ruff pytest

if ! command -v tmux >/dev/null 2>&1 && command -v apt-get >/dev/null 2>&1; then
  sudo apt-get update -qq
  sudo apt-get install -y -qq tmux
fi

# Move Docker storage off a small root overlay when /tmp sits on a separate,
# substantially larger volume with no existing containers.
root_avail_kb=$(df -Pk / | awk 'NR==2 {print $4}')
tmp_avail_kb=$(df -Pk /tmp | awk 'NR==2 {print $4}')
root_dev=$(df -Pk / | awk 'NR==2 {print $1}')
tmp_dev=$(df -Pk /tmp | awk 'NR==2 {print $1}')
if [ "$tmp_dev" != "$root_dev" ] && [ "$tmp_avail_kb" -gt $((root_avail_kb * 2)) ] \
   && [ ! -f /etc/docker/daemon.json ] \
   && [ -z "$(sudo ls -A /var/lib/docker/containers 2>/dev/null || true)" ]; then
  sudo mkdir -p /etc/docker /tmp/docker-data
  sudo chmod 0710 /tmp/docker-data
  sudo python3 -c "import os; [os.removexattr('/tmp/docker-data', a) for a in ('system.posix_acl_default', 'system.posix_acl_access') if a in os.listxattr('/tmp/docker-data')]"
  printf '{"data-root": "/tmp/docker-data"}\n' | sudo tee /etc/docker/daemon.json >/dev/null
  if [ -x /usr/local/share/docker-init.sh ]; then
    sudo pkill -x dockerd || true
    sudo pkill -x containerd || true
    for _ in $(seq 1 20); do
      pgrep -x dockerd >/dev/null || break
      sleep 0.5
    done
    sudo rm -f /var/run/docker.pid /var/run/docker/containerd/containerd.pid
    sudo setsid /usr/local/share/docker-init.sh </dev/null >/tmp/docker-init.log 2>&1
    for _ in $(seq 1 30); do
      docker info >/dev/null 2>&1 && break
      sleep 1
    done
  fi
fi
