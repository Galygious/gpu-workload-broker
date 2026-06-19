# Migration Notes

This publishable project was spun out from a working local prototype in
`/root/gpu-broker`.

## Copied And Refactored

- Core broker HTTP service, profile transition lock, active request accounting,
  idle eviction, VRAM polling, health checks, SQLite state, JSONL logging, SSE
  events, dashboard, and proxy routes.
- Control endpoints including status, profiles, acquire, release, lock, unlock,
  free, events, and admin reconcile.
- Proxy hardening that skips upstream `Server` and `Date` response headers so
  `BaseHTTPRequestHandler` does not emit duplicates.
- Stream disconnect handling for `BrokenPipeError` and `ConnectionResetError`.
- Command-array execution model that can run host, systemd, Docker, Proxmox/LXC,
  or other service-management commands without hardcoding a platform.

## Still Local Or Private

- The production config at `/etc/gpu-broker/config.yaml`.
- The production SQLite state DB and JSONL logs.
- Host-specific systemd units and helper scripts.
- Real container IDs, LAN addresses, hostnames, service names, model names, API
  keys, and any personal routing policy.
- Any unrelated local LiteLLM callback or web-search injection policy.

## Run Tests

```bash
cd /root/gpu-workload-broker
python3 -m venv .venv
. .venv/bin/activate
pip install -e ".[test]"
pytest
```

## Publish Later

```bash
cd /root/gpu-workload-broker
git init
git add .
git commit -m "Initial GPU Workload Broker release"
git branch -M main
git remote add origin git@github.com:YOURUSER/gpu-workload-broker.git
git push -u origin main
```

Before publishing, review examples and docs one more time for local-only
details, decide whether the MIT license is the desired license, and consider
adding CI, typed config models, authentication middleware, and a WebSocket-capable
proxy gateway.
