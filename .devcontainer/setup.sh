#!/usr/bin/env bash
set -euo pipefail

if ! python3 -c "import fastapi, pymongo, kafka, yaml" >/dev/null 2>&1; then
  python3 -m pip install --no-cache-dir -r requirements.txt -r deploy/dashboard/requirements/api.txt ruff pytest
fi

if ! command -v tmux >/dev/null 2>&1 && command -v apt-get >/dev/null 2>&1; then
  sudo apt-get update -qq
  sudo apt-get install -y -qq tmux
fi

# Put Docker images/build cache on /tmp/docker-data when /tmp sits on a much larger
# disk than /, using classic overlay2 (avoiding containerd-snapshotter's /tmp ACL bug).
# Stateful HDFS + MongoDB data persists in ./.docker-state/ on the workspace volume.
root_avail_kb=$(df -Pk / | awk 'NR==2 {print $4}')
tmp_avail_kb=$(df -Pk /tmp | awk 'NR==2 {print $4}')
root_dev=$(df -Pk / | awk 'NR==2 {print $1}')
tmp_dev=$(df -Pk /tmp | awk 'NR==2 {print $1}')
if [ "$tmp_dev" != "$root_dev" ] && [ "$tmp_avail_kb" -gt $((root_avail_kb * 2)) ]; then
  desired='{"data-root": "/tmp/docker-data", "features": {"containerd-snapshotter": false}}'
  current=$(cat /etc/docker/daemon.json 2>/dev/null || true)
  has_acl=$(sudo python3 -c "import os; p='/tmp/docker-data'; print(1 if os.path.isdir(p) and any(a in os.listxattr(p) for a in ('system.posix_acl_default','system.posix_acl_access')) else 0)" 2>/dev/null || echo 0)
  if [ "$current" != "$desired" ] || [ "$has_acl" = "1" ]; then
    sudo mkdir -p /etc/docker /tmp/docker-data
    sudo chmod 0755 /tmp/docker-data
    sudo python3 -c "import os; [os.removexattr('/tmp/docker-data', a) for a in ('system.posix_acl_default', 'system.posix_acl_access') if a in os.listxattr('/tmp/docker-data')]"
    printf '%s\n' "$desired" | sudo tee /etc/docker/daemon.json >/dev/null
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
fi
