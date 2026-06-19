# GPU Workload Broker

GPU Workload Broker is a small, config-driven control plane for machines that
cannot keep every GPU-heavy service loaded at once. It serializes profile
transitions, starts and stops configured workloads, waits for VRAM, health-checks
the selected backend, and proxies HTTP requests through profile-aware routes.

It is useful for homelabs and single-node inference hosts where services such as
OpenAI-compatible llama servers, TTS containers, image generation UIs, and
speech/STT stacks compete for the same VRAM.

## Architecture

The broker runs one Python HTTP service with:

- a global transition lock so only one profile change runs at a time;
- configured profile start and stop command arrays;
- health checks over HTTP or TCP;
- optional VRAM polling through `nvidia-smi`;
- SQLite state for current profile, locks, and transition history;
- JSONL operational logs;
- active request counters and drain-before-stop behavior;
- HTTP proxy prefixes like `/proxy/llm/v1/chat/completions`;
- dashboard and status/control APIs.

The broker intentionally treats service managers as configuration. A profile can
start a host systemd unit, a Docker container, a Proxmox/LXC service, or any
other command you choose.

## Concepts

- **Profile**: one GPU workload mode, such as `llama-server`, `tts`, or
  `image-ui`. A profile defines start/stop commands, conflicts, health checks,
  optional upstream URL, VRAM requirements, and idle timeouts.
- **Route**: an HTTP path prefix mapped to a profile and upstream. Requests to
  that prefix acquire the profile before proxying.
- **Conflict**: another profile that must be stopped before this profile starts.
- **Idle timeout**: automatic stop after a profile has had no active requests for
  a configured duration.
- **Lock**: a manual hold that prevents conflicting profile transitions.
- **Acquire**: make a profile ready, stopping conflicts and starting the target.
- **Release**: clear the profile's last-used marker. It does not forcibly stop
  active work.

## Install

```bash
python3 -m venv .venv
. .venv/bin/activate
pip install -e ".[test]"
```

Validate a config:

```bash
gpu-broker --config configs/config.example.yaml --validate
```

Run locally:

```bash
gpu-broker --config configs/config.example.yaml
```

Then inspect:

```bash
curl http://127.0.0.1:19100/api/status
curl -X POST http://127.0.0.1:19100/api/acquire/llama-server
curl -X POST http://127.0.0.1:19100/api/free
```

## Configuration

See [configs/config.example.yaml](configs/config.example.yaml) for a complete
safe example. Real configs should live outside the repo, commonly at
`/etc/gpu-broker/config.yaml`.

Durations accept plain seconds or suffixes such as `30s`, `10m`, and `4h`.
Commands are arrays, not shell strings:

```yaml
profiles:
  llama-server:
    kind: systemd
    upstream: http://127.0.0.1:18080
    start:
      - ["systemctl", "start", "llama-server.service"]
    stop:
      - ["systemctl", "stop", "llama-server.service"]
    health:
      url: http://127.0.0.1:18080/health
      retries: 60
    conflicts: ["tts"]
    vram_required_mb:
      "0": 12000
    idle_timeout_off: 20m
```

## Systemd

The sample unit in [systemd/gpu-broker.service](systemd/gpu-broker.service)
assumes the package is installed in a virtualenv at `/opt/gpu-workload-broker`
and the config is at `/etc/gpu-broker/config.yaml`.

```bash
sudo install -d /etc/gpu-broker /var/lib/gpu-broker /var/log/gpu-broker
sudo cp configs/config.example.yaml /etc/gpu-broker/config.yaml
sudo cp systemd/gpu-broker.service /etc/systemd/system/gpu-broker.service
sudo systemctl daemon-reload
sudo systemctl enable --now gpu-broker.service
```

Adjust paths and user permissions for your host.

## Examples

- [examples/systemd-llama-server.yaml](examples/systemd-llama-server.yaml)
  shows an OpenAI-compatible llama-server managed through systemd.
- [examples/docker-nim-tts.yaml](examples/docker-nim-tts.yaml) shows a Docker
  TTS container with a health endpoint.
- [examples/proxmox-lxc-services.yaml](examples/proxmox-lxc-services.yaml)
  shows generic LXC commands through `pct exec`.

All examples use documentation IPs and generic names.

## HTTP API

- `GET /api/status`
- `GET /api/profiles`
- `POST /api/acquire/{profile}`
- `POST /api/release/{profile}`
- `POST /api/lock/{profile}` with JSON body `{"ttl":"4h","reason":"maintenance"}`
- `DELETE /api/lock/{profile}`
- `POST /api/free`
- `GET /api/events`
- `POST /api/admin/reconcile`
- `/proxy/<route>/*` for configured proxy prefixes

## Security

This service can execute arbitrary configured commands. Treat write access to
the config and control API as root-equivalent on the GPU host.

Recommended defaults:

- bind the control API to `127.0.0.1` or a private LAN only;
- put any public access behind a separate authenticated reverse proxy;
- do not expose `/api/free`, `/api/acquire/*`, or lock endpoints to the public
  internet;
- keep real configs, state databases, logs, API keys, and env files out of Git;
- run with the least privilege that can still control the configured services.

## Known Limitations

- The bundled stdlib gateway does normal HTTP/audio/multipart proxying, but it
  does not proxy WebSocket upgrades. For WebSocket apps, acquire the profile
  first and keep the WebSocket route direct, or place a WebSocket-capable gateway
  in front.
- VRAM polling currently shells out to `nvidia-smi`.
- Command execution is deliberately generic; validation cannot prove your
  commands are safe or reversible.
