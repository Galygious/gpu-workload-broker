#!/usr/bin/env python3
import argparse
import contextlib
import json
import os
import queue
import shlex
import signal
import socket
import sqlite3
import subprocess
import threading
import time
import urllib.parse
from dataclasses import dataclass, field
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

import httpx
import yaml
from zoneinfo import ZoneInfo


DEFAULT_CONFIG = "/etc/gpu-broker/config.yaml"
DEFAULT_STATE_DB = "/var/lib/gpu-broker/state.sqlite"
DEFAULT_LOG_FILE = "/var/log/gpu-broker/broker.jsonl"
HOP_BY_HOP_HEADERS = {
    "connection",
    "keep-alive",
    "proxy-authenticate",
    "proxy-authorization",
    "te",
    "trailer",
    "transfer-encoding",
    "upgrade",
}
UPSTREAM_RESPONSE_HEADERS_TO_SKIP = HOP_BY_HOP_HEADERS | {"server", "date"}


def now_ts() -> float:
    return time.time()


def parse_duration(value: str | int | float | None, default_seconds: int = 0) -> int:
    if value is None:
        return default_seconds
    if isinstance(value, (int, float)):
        return int(value)
    text = str(value).strip().lower()
    if not text:
        return default_seconds
    units = {
        "s": 1,
        "sec": 1,
        "secs": 1,
        "second": 1,
        "seconds": 1,
        "m": 60,
        "min": 60,
        "mins": 60,
        "minute": 60,
        "minutes": 60,
        "h": 3600,
        "hr": 3600,
        "hrs": 3600,
        "hour": 3600,
        "hours": 3600,
    }
    for suffix, multiplier in units.items():
        if text.endswith(suffix):
            return int(float(text[: -len(suffix)].strip()) * multiplier)
    return int(float(text))


def json_bytes(data: Any) -> bytes:
    return json.dumps(data, indent=2, sort_keys=True).encode("utf-8")


def filter_proxy_response_headers(headers: Any) -> dict[str, str]:
    """Return response headers that are safe to forward through BaseHTTPRequestHandler."""
    return {
        key: value
        for key, value in headers.items()
        if key.lower() not in UPSTREAM_RESPONSE_HEADERS_TO_SKIP
    }


@dataclass
class HealthCheck:
    url: str | None = None
    tcp: str | None = None
    timeout_seconds: int = 5
    retries: int = 1


@dataclass
class Profile:
    name: str
    kind: str
    upstream: str | None = None
    start: list[list[str]] = field(default_factory=list)
    stop: list[list[str]] = field(default_factory=list)
    health: HealthCheck = field(default_factory=HealthCheck)
    conflicts: list[str] = field(default_factory=list)
    vram_required_mb: dict[str, int] = field(default_factory=dict)
    idle_timeout_work: int = 0
    idle_timeout_off: int = 0
    killable_on_emergency: bool = False


@dataclass
class Route:
    prefix: str
    profile: str
    upstream: str


class Config:
    def __init__(self, path: str):
        self.path = path
        with open(path, "r", encoding="utf-8") as handle:
            raw = yaml.safe_load(handle) or {}
        self.raw = raw
        broker = raw.get("broker", {})
        bind = broker.get("bind", {})
        self.control_bind = bind.get("control", "127.0.0.1:19100")
        self.lan_bind = bind.get("lan")
        self.timezone = broker.get("timezone", "America/Chicago")
        self.state_db = broker.get("state_db", DEFAULT_STATE_DB)
        self.log_file = broker.get("log_file", DEFAULT_LOG_FILE)
        self.vram_poll_seconds = int(broker.get("vram_poll_seconds", 1))
        self.idle_scan_seconds = int(broker.get("idle_scan_seconds", 30))
        self.transition_lock_timeout_seconds = int(broker.get("transition_lock_timeout_seconds", 900))
        self.command_timeout_seconds = int(broker.get("command_timeout_seconds", 120))
        self.stop_timeout_seconds = int(broker.get("stop_timeout_seconds", 240))
        self.start_timeout_seconds = int(broker.get("start_timeout_seconds", 900))
        self.drain_timeout_seconds = int(broker.get("drain_timeout_seconds", 1800))
        self.profiles: dict[str, Profile] = {}
        for name, item in (raw.get("profiles") or {}).items():
            health = item.get("health") or {}
            self.profiles[name] = Profile(
                name=name,
                kind=item.get("kind", "service"),
                upstream=item.get("upstream"),
                start=item.get("start") or [],
                stop=item.get("stop") or [],
                health=HealthCheck(
                    url=health.get("url"),
                    tcp=health.get("tcp"),
                    timeout_seconds=int(health.get("timeout_seconds", 5)),
                    retries=int(health.get("retries", 1)),
                ),
                conflicts=item.get("conflicts") or [],
                vram_required_mb={str(k): int(v) for k, v in (item.get("vram_required_mb") or {}).items()},
                idle_timeout_work=parse_duration(item.get("idle_timeout_work"), 0),
                idle_timeout_off=parse_duration(item.get("idle_timeout_off"), 0),
                killable_on_emergency=bool(item.get("killable_on_emergency", False)),
            )
        self.routes: list[Route] = []
        for item in raw.get("routes") or []:
            profile = item["profile"]
            if profile not in self.profiles:
                raise ValueError(f"route {item['prefix']} references unknown profile {profile}")
            upstream = item.get("upstream") or self.profiles[profile].upstream
            if not upstream:
                raise ValueError(f"route {item['prefix']} has no upstream")
            self.routes.append(Route(prefix=item["prefix"].rstrip("/"), profile=profile, upstream=upstream.rstrip("/")))
        self.non_gpu_services = raw.get("non_gpu_services") or {}
        self.media = raw.get("media") or {}
        self.policies = raw.get("policies") or {}
        self.validate()

    def validate(self) -> None:
        for name, profile in self.profiles.items():
            for conflict in profile.conflicts:
                if conflict not in self.profiles:
                    raise ValueError(f"profile {name} references unknown conflict {conflict}")
        for route in self.routes:
            if route.profile not in self.profiles:
                raise ValueError(f"route {route.prefix} references unknown profile {route.profile}")


class StateStore:
    def __init__(self, path: str):
        self.path = path
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        self.lock = threading.RLock()
        self.conn = sqlite3.connect(path, check_same_thread=False)
        self.conn.row_factory = sqlite3.Row
        self._init()

    def _init(self) -> None:
        with self.conn:
            self.conn.execute("create table if not exists kv (key text primary key, value text not null)")
            self.conn.execute(
                "create table if not exists locks (profile text primary key, reason text, expires_at real, created_at real not null)"
            )
            self.conn.execute(
                "create table if not exists transitions (id integer primary key autoincrement, ts real not null, phase text not null, profile text, detail text)"
            )

    def get(self, key: str, default: Any = None) -> Any:
        with self.lock:
            row = self.conn.execute("select value from kv where key=?", (key,)).fetchone()
        return json.loads(row["value"]) if row else default

    def set(self, key: str, value: Any) -> None:
        with self.lock, self.conn:
            self.conn.execute("replace into kv(key,value) values(?,?)", (key, json.dumps(value)))

    def delete(self, key: str) -> None:
        with self.lock, self.conn:
            self.conn.execute("delete from kv where key=?", (key,))

    def add_transition(self, phase: str, profile: str | None = None, detail: Any = None) -> None:
        with self.lock, self.conn:
            self.conn.execute(
                "insert into transitions(ts,phase,profile,detail) values(?,?,?,?)",
                (now_ts(), phase, profile, json.dumps(detail or {})),
            )

    def transitions(self, limit: int = 25) -> list[dict[str, Any]]:
        with self.lock:
            rows = self.conn.execute(
                "select ts,phase,profile,detail from transitions order by id desc limit ?", (limit,)
            ).fetchall()
        return [
            {
                "ts": row["ts"],
                "phase": row["phase"],
                "profile": row["profile"],
                "detail": json.loads(row["detail"] or "{}"),
            }
            for row in rows
        ]

    def put_lock(self, profile: str, reason: str, expires_at: float | None) -> None:
        with self.lock, self.conn:
            self.conn.execute(
                "replace into locks(profile,reason,expires_at,created_at) values(?,?,?,?)",
                (profile, reason, expires_at, now_ts()),
            )

    def delete_lock(self, profile: str) -> None:
        with self.lock, self.conn:
            self.conn.execute("delete from locks where profile=?", (profile,))

    def locks(self) -> dict[str, dict[str, Any]]:
        current = now_ts()
        with self.lock, self.conn:
            self.conn.execute("delete from locks where expires_at is not null and expires_at <= ?", (current,))
            rows = self.conn.execute("select * from locks").fetchall()
        return {
            row["profile"]: {
                "reason": row["reason"],
                "expires_at": row["expires_at"],
                "created_at": row["created_at"],
            }
            for row in rows
        }


class BrokerError(Exception):
    def __init__(self, message: str, phase: str = "error", profile: str | None = None, retry_after: int = 30):
        super().__init__(message)
        self.phase = phase
        self.profile = profile
        self.retry_after = retry_after


class Broker:
    def __init__(self, config: Config):
        self.config = config
        self.state = StateStore(config.state_db)
        Path(config.log_file).parent.mkdir(parents=True, exist_ok=True)
        self.log_path = config.log_file
        self.transition_lock = threading.RLock()
        self.active_lock = threading.RLock()
        self.active_requests: dict[str, int] = {}
        self.event_subscribers: list[queue.Queue[dict[str, Any]]] = []
        self.shutdown = threading.Event()
        self.current_phase = "idle"
        self.current_profile = self.state.get("current_profile")
        self.idle_thread = threading.Thread(target=self._idle_loop, name="gpu-broker-idle", daemon=True)
        self.idle_thread.start()

    def log(self, event: str, **fields: Any) -> None:
        record = {"ts": now_ts(), "event": event, **fields}
        with open(self.log_path, "a", encoding="utf-8") as handle:
            handle.write(json.dumps(record, sort_keys=True) + "\n")
        self._publish(record)

    def _publish(self, event: dict[str, Any]) -> None:
        for subscriber in list(self.event_subscribers):
            with contextlib.suppress(Exception):
                subscriber.put_nowait(event)

    def subscribe(self) -> queue.Queue[dict[str, Any]]:
        q: queue.Queue[dict[str, Any]] = queue.Queue(maxsize=100)
        self.event_subscribers.append(q)
        return q

    def unsubscribe(self, q: queue.Queue[dict[str, Any]]) -> None:
        with contextlib.suppress(ValueError):
            self.event_subscribers.remove(q)

    def in_work_hours(self) -> bool:
        tz = ZoneInfo(self.config.timezone)
        dt = datetime.now(tz)
        return dt.weekday() < 5 and 8 <= dt.hour < 17 or (dt.weekday() < 5 and dt.hour == 17 and dt.minute < 30)

    def run_command(self, command: list[str], timeout: int | None = None) -> dict[str, Any]:
        timeout = timeout or self.config.command_timeout_seconds
        self.log("command_start", command=command)
        try:
            completed = subprocess.run(
                command,
                check=False,
                text=True,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                timeout=timeout,
            )
        except subprocess.TimeoutExpired as exc:
            self.log("command_timeout", command=command, timeout=timeout)
            raise BrokerError(f"command timed out after {timeout}s: {shlex.join(command)}", phase="command_timeout") from exc
        result = {
            "command": command,
            "returncode": completed.returncode,
            "stdout": completed.stdout[-4000:],
            "stderr": completed.stderr[-4000:],
        }
        self.log("command_finish", **result)
        if completed.returncode != 0:
            raise BrokerError(
                f"command failed ({completed.returncode}): {shlex.join(command)}: {completed.stderr.strip() or completed.stdout.strip()}",
                phase="command_failed",
            )
        return result

    def gpu_status(self) -> dict[str, Any]:
        gpus: list[dict[str, Any]] = []
        processes: list[dict[str, Any]] = []
        try:
            gpu_out = subprocess.check_output(
                [
                    "nvidia-smi",
                    "--query-gpu=index,uuid,name,memory.total,memory.used,memory.free,utilization.gpu",
                    "--format=csv,noheader,nounits",
                ],
                text=True,
                timeout=10,
            )
            for line in gpu_out.splitlines():
                parts = [p.strip() for p in line.split(",")]
                if len(parts) >= 7:
                    gpus.append(
                        {
                            "index": parts[0],
                            "uuid": parts[1],
                            "name": parts[2],
                            "memory_total_mb": int(parts[3]),
                            "memory_used_mb": int(parts[4]),
                            "memory_free_mb": int(parts[5]),
                            "utilization_gpu_percent": int(parts[6]),
                        }
                    )
            with contextlib.suppress(subprocess.CalledProcessError):
                proc_out = subprocess.check_output(
                    [
                        "nvidia-smi",
                        "--query-compute-apps=gpu_uuid,pid,process_name,used_memory",
                        "--format=csv,noheader,nounits",
                    ],
                    text=True,
                    timeout=10,
                    stderr=subprocess.DEVNULL,
                )
                for line in proc_out.splitlines():
                    parts = [p.strip() for p in line.split(",")]
                    if len(parts) >= 4:
                        processes.append(
                            {
                                "gpu_uuid": parts[0],
                                "pid": parts[1],
                                "process_name": parts[2],
                                "used_memory_mb": int(parts[3]),
                            }
                        )
        except Exception as exc:
            return {"ok": False, "error": str(exc), "gpus": [], "processes": []}
        return {"ok": True, "gpus": gpus, "processes": processes}

    def enough_vram(self, profile: Profile) -> tuple[bool, dict[str, Any]]:
        status = self.gpu_status()
        if not status["ok"]:
            return False, status
        by_index = {str(item["index"]): item for item in status["gpus"]}
        missing = []
        for index, required in profile.vram_required_mb.items():
            free = by_index.get(str(index), {}).get("memory_free_mb", 0)
            if free < required:
                missing.append({"gpu": index, "required_mb": required, "free_mb": free})
        return not missing, {"missing": missing, "gpu": status}

    def check_health(
        self, profile: Profile, retries: int | None = None, timeout_override: float | None = None
    ) -> tuple[bool, str]:
        health = profile.health
        retries = retries or max(1, health.retries)
        timeout_seconds = timeout_override if timeout_override is not None else health.timeout_seconds
        last = "no health check configured"
        for _ in range(retries):
            if health.url:
                try:
                    with httpx.Client(timeout=timeout_seconds, follow_redirects=True) as client:
                        resp = client.get(health.url)
                    if 200 <= resp.status_code < 500:
                        return True, f"http {resp.status_code}"
                    last = f"http {resp.status_code}"
                except Exception as exc:
                    last = str(exc)
            elif health.tcp:
                host, port = health.tcp.rsplit(":", 1)
                try:
                    with socket.create_connection((host, int(port)), timeout=timeout_seconds):
                        return True, "tcp ok"
                except Exception as exc:
                    last = str(exc)
            else:
                return True, last
            time.sleep(self.config.vram_poll_seconds)
        return False, last

    def profile_snapshot(self, live: bool = False) -> dict[str, Any]:
        profiles = {}
        for name, profile in self.config.profiles.items():
            if live:
                ok, detail = self.check_health(profile, retries=1, timeout_override=0.35)
            else:
                ok = self.current_profile == name
                detail = "current broker profile" if ok else "live check skipped"
            profiles[name] = {
                "kind": profile.kind,
                "healthy": ok,
                "health_detail": detail,
                "upstream": profile.upstream,
                "active_requests": self.active_requests.get(name, 0),
                "conflicts": profile.conflicts,
                "idle_timeout_work_seconds": profile.idle_timeout_work,
                "idle_timeout_off_seconds": profile.idle_timeout_off,
            }
        return profiles

    def status(self, live: bool = False) -> dict[str, Any]:
        locks = self.state.locks()
        return {
            "ok": True,
            "phase": self.current_phase,
            "current_profile": self.current_profile,
            "work_hours": self.in_work_hours(),
            "gpu": self.gpu_status(),
            "active_requests": dict(self.active_requests),
            "locks": locks,
            "profiles": self.profile_snapshot(live=live),
            "non_gpu_services": self.config.non_gpu_services,
            "recent_transitions": self.state.transitions(20),
        }

    def wait_for_inactive(self, profile_name: str, timeout: int | None = None) -> None:
        deadline = now_ts() + (timeout or self.config.drain_timeout_seconds)
        while now_ts() < deadline:
            with self.active_lock:
                active = self.active_requests.get(profile_name, 0)
            if active <= 0:
                return
            self.current_phase = "draining"
            time.sleep(1)
        raise BrokerError(f"timed out waiting for active requests on {profile_name}", "draining", profile_name)

    def stop_profile(self, name: str, emergency: bool = False) -> None:
        profile = self.config.profiles[name]
        if emergency and not profile.killable_on_emergency:
            self.wait_for_inactive(name)
        else:
            self.wait_for_inactive(name)
        self.current_phase = "stopping_conflicts"
        self.state.add_transition("stopping", name)
        for command in profile.stop:
            self.run_command(command, timeout=self.config.stop_timeout_seconds)
        self.state.add_transition("stopped", name)
        self.log("profile_stopped", profile=name)
        if self.current_profile == name:
            self.current_profile = None
            self.state.delete("current_profile")

    def wait_for_vram(self, profile: Profile) -> None:
        if not profile.vram_required_mb:
            return
        self.current_phase = "waiting_vram"
        deadline = now_ts() + self.config.stop_timeout_seconds
        last: dict[str, Any] = {}
        while now_ts() < deadline:
            ok, detail = self.enough_vram(profile)
            last = detail
            if ok:
                return
            time.sleep(self.config.vram_poll_seconds)
        raise BrokerError(f"VRAM did not free for {profile.name}: {last}", "waiting_vram", profile.name)

    def start_profile(self, name: str) -> None:
        profile = self.config.profiles[name]
        self.current_phase = "starting"
        self.state.add_transition("starting", name)
        for command in profile.start:
            self.run_command(command, timeout=self.config.start_timeout_seconds)
        self.current_phase = "healthchecking"
        ok, detail = self.check_health(profile, retries=max(1, profile.health.retries))
        if not ok:
            self.state.add_transition("failed", name, {"health": detail})
            raise BrokerError(f"profile {name} failed health check: {detail}", "healthchecking", name)
        self.current_profile = name
        self.state.set("current_profile", name)
        self.state.set(f"last_used:{name}", now_ts())
        self.current_phase = "ready"
        self.state.add_transition("ready", name)
        self.log("profile_ready", profile=name, health=detail)

    def acquire(self, name: str, reason: str = "request") -> dict[str, Any]:
        if name not in self.config.profiles:
            raise BrokerError(f"unknown profile {name}", "acquire", name)
        with self.transition_lock:
            profile = self.config.profiles[name]
            self.log("acquire_requested", profile=name, reason=reason)
            if self.current_profile == name:
                ok, detail = self.check_health(profile, retries=1)
                if ok:
                    self.state.set(f"last_used:{name}", now_ts())
                    self.current_phase = "ready"
                    return {"profile": name, "ready": True, "already_ready": True, "health": detail}
            locks = self.state.locks()
            for locked_profile in locks:
                if locked_profile != name and (locked_profile in profile.conflicts or name in self.config.profiles[locked_profile].conflicts):
                    raise BrokerError(f"profile {locked_profile} is locked and conflicts with {name}", "locked", name)
            conflicts = set(profile.conflicts)
            if self.current_profile and self.current_profile != name:
                conflicts.add(self.current_profile)
            for conflict in list(conflicts):
                if conflict not in self.config.profiles:
                    continue
                conflict_profile = self.config.profiles[conflict]
                healthy, _ = self.check_health(conflict_profile, retries=1)
                if healthy or self.current_profile == conflict:
                    self.stop_profile(conflict)
            self.wait_for_vram(profile)
            self.start_profile(name)
            return {"profile": name, "ready": True, "already_ready": False}

    @contextlib.contextmanager
    def request_context(self, profile_name: str):
        with self.active_lock:
            self.active_requests[profile_name] = self.active_requests.get(profile_name, 0) + 1
        try:
            self.state.set(f"last_used:{profile_name}", now_ts())
            yield
        finally:
            with self.active_lock:
                self.active_requests[profile_name] = max(0, self.active_requests.get(profile_name, 0) - 1)
            self.state.set(f"last_used:{profile_name}", now_ts())

    def release(self, profile_name: str) -> dict[str, Any]:
        self.state.delete(f"last_used:{profile_name}")
        return {"profile": profile_name, "released": True}

    def lock_profile(self, profile_name: str, ttl: str | int | None, reason: str) -> dict[str, Any]:
        if profile_name not in self.config.profiles:
            raise BrokerError(f"unknown profile {profile_name}", "lock", profile_name)
        seconds = parse_duration(ttl, 0)
        expires_at = now_ts() + seconds if seconds else None
        self.state.put_lock(profile_name, reason, expires_at)
        return {"profile": profile_name, "locked": True, "expires_at": expires_at, "reason": reason}

    def unlock_profile(self, profile_name: str) -> dict[str, Any]:
        self.state.delete_lock(profile_name)
        return {"profile": profile_name, "locked": False}

    def free(self) -> dict[str, Any]:
        stopped = []
        with self.transition_lock:
            for name, profile in self.config.profiles.items():
                ok, _ = self.check_health(profile, retries=1)
                if ok:
                    self.stop_profile(name, emergency=True)
                    stopped.append(name)
            self.current_phase = "idle"
        return {"freed": True, "stopped": stopped}

    def reconcile(self) -> dict[str, Any]:
        remembered = self.current_profile or self.state.get("current_profile")
        if remembered in self.config.profiles:
            ok, detail = self.check_health(self.config.profiles[remembered], retries=1, timeout_override=1)
            if ok:
                self.current_profile = remembered
                self.state.set("current_profile", remembered)
                self.current_phase = "ready"
                healthy = [{"profile": remembered, "detail": detail}]
                self.log("reconcile", healthy=healthy, current_profile=self.current_profile, fast=True)
                return {"healthy": healthy, "current_profile": self.current_profile, "phase": self.current_phase}
        healthy = []
        for name, profile in self.config.profiles.items():
            ok, detail = self.check_health(profile, retries=1, timeout_override=0.5)
            if ok:
                healthy.append({"profile": name, "detail": detail})
        if len(healthy) == 1:
            self.current_profile = healthy[0]["profile"]
            self.state.set("current_profile", self.current_profile)
            self.current_phase = "ready"
        elif not healthy:
            self.current_profile = None
            self.state.delete("current_profile")
            self.current_phase = "idle"
        else:
            self.current_phase = "ambiguous"
        self.log("reconcile", healthy=healthy, current_profile=self.current_profile)
        return {"healthy": healthy, "current_profile": self.current_profile, "phase": self.current_phase}

    def _idle_loop(self) -> None:
        while not self.shutdown.wait(self.config.idle_scan_seconds):
            try:
                self.evict_idle()
            except Exception as exc:
                self.log("idle_loop_error", error=str(exc))

    def evict_idle(self) -> None:
        profile_name = self.current_profile
        if not profile_name or profile_name not in self.config.profiles:
            return
        if profile_name in self.state.locks():
            return
        with self.active_lock:
            if self.active_requests.get(profile_name, 0) > 0:
                return
        profile = self.config.profiles[profile_name]
        timeout = profile.idle_timeout_work if self.in_work_hours() else profile.idle_timeout_off
        if timeout <= 0:
            return
        last_used = self.state.get(f"last_used:{profile_name}", now_ts())
        idle = now_ts() - float(last_used)
        if idle >= timeout:
            with self.transition_lock:
                with self.active_lock:
                    if self.active_requests.get(profile_name, 0) > 0:
                        return
                self.log("idle_evict", profile=profile_name, idle_seconds=int(idle), timeout_seconds=timeout)
                self.stop_profile(profile_name)
                self.current_phase = "idle"

    def route_for_path(self, path: str) -> tuple[Route, str] | None:
        parsed_path = urllib.parse.urlsplit(path).path
        matches = [route for route in self.config.routes if parsed_path == route.prefix or parsed_path.startswith(route.prefix + "/")]
        if not matches:
            return None
        route = max(matches, key=lambda r: len(r.prefix))
        suffix = parsed_path[len(route.prefix) :]
        if not suffix:
            suffix = "/"
        query = urllib.parse.urlsplit(path).query
        if query:
            suffix += "?" + query
        return route, suffix


class BrokerHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    broker: Broker

    def log_message(self, fmt: str, *args: Any) -> None:
        self.broker.log("http", client=self.client_address[0], message=fmt % args)

    def send_json(self, status: int, payload: Any, headers: dict[str, str] | None = None) -> None:
        body = json_bytes(payload)
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        if headers:
            for key, value in headers.items():
                self.send_header(key, value)
        self.end_headers()
        if self.command != "HEAD":
            try:
                self.wfile.write(body)
            except (BrokenPipeError, ConnectionResetError):
                self.broker.log("client_disconnected", path=self.path)

    def read_body(self) -> bytes:
        length = int(self.headers.get("Content-Length", "0") or "0")
        return self.rfile.read(length) if length else b""

    def do_HEAD(self) -> None:
        self.do_GET()

    def do_GET(self) -> None:
        if self.path in ("/", "/dashboard"):
            self.send_dashboard()
            return
        if self.path == "/api/status":
            live = urllib.parse.parse_qs(urllib.parse.urlsplit(self.path).query).get("live", ["0"])[0] in {"1", "true", "yes"}
            self.send_json(200, self.broker.status(live=live))
            return
        if self.path == "/api/profiles":
            live = urllib.parse.parse_qs(urllib.parse.urlsplit(self.path).query).get("live", ["0"])[0] in {"1", "true", "yes"}
            self.send_json(200, {"profiles": self.broker.profile_snapshot(live=live)})
            return
        if self.path == "/api/events":
            self.send_events()
            return
        routed = self.broker.route_for_path(self.path)
        if routed:
            self.proxy(routed)
            return
        self.send_json(404, {"error": "not found"})

    def do_POST(self) -> None:
        body = self.read_body()
        if self.path.startswith("/api/acquire/"):
            profile = urllib.parse.unquote(self.path.rsplit("/", 1)[-1])
            self.handle_broker_call(lambda: self.broker.acquire(profile, "api"))
            return
        if self.path.startswith("/api/release/"):
            profile = urllib.parse.unquote(self.path.rsplit("/", 1)[-1])
            self.handle_broker_call(lambda: self.broker.release(profile))
            return
        if self.path.startswith("/api/lock/"):
            profile = urllib.parse.unquote(self.path.rsplit("/", 1)[-1])
            try:
                payload = json.loads(body or b"{}")
            except Exception:
                payload = {}
            self.handle_broker_call(
                lambda: self.broker.lock_profile(profile, payload.get("ttl"), payload.get("reason", "manual"))
            )
            return
        if self.path == "/api/free":
            self.handle_broker_call(self.broker.free)
            return
        if self.path == "/api/admin/reconcile":
            self.handle_broker_call(self.broker.reconcile)
            return
        routed = self.broker.route_for_path(self.path)
        if routed:
            self.proxy(routed, body=body)
            return
        self.send_json(404, {"error": "not found"})

    def do_DELETE(self) -> None:
        if self.path.startswith("/api/lock/"):
            profile = urllib.parse.unquote(self.path.rsplit("/", 1)[-1])
            self.handle_broker_call(lambda: self.broker.unlock_profile(profile))
            return
        self.send_json(404, {"error": "not found"})

    def handle_broker_call(self, func) -> None:
        try:
            payload = func()
            self.send_json(200, payload)
        except BrokerError as exc:
            self.send_json(
                503,
                {"error": str(exc), "phase": exc.phase, "profile": exc.profile, "retry_after_seconds": exc.retry_after},
                {"Retry-After": str(exc.retry_after)},
            )
        except Exception as exc:
            self.broker.log("api_error", error=str(exc))
            self.send_json(500, {"error": str(exc)})

    def send_dashboard(self) -> None:
        body = b"""<!doctype html>
<html><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>GPU Broker</title><style>
body{font-family:system-ui,-apple-system,Segoe UI,sans-serif;margin:0;background:#111;color:#eee}
main{max-width:1180px;margin:0 auto;padding:24px} pre{white-space:pre-wrap;background:#1d1f21;padding:16px;border-radius:8px}
button{margin:4px;padding:8px 10px;border-radius:6px;border:1px solid #555;background:#222;color:#eee;cursor:pointer}
</style></head><body><main><h1>GPU Broker</h1><div id="actions"></div><pre id="status">loading...</pre></main>
<script>
async function api(path, opts){const r=await fetch(path, opts); return await r.json();}
async function refresh(){
 const s=await api('/api/status'); document.getElementById('status').textContent=JSON.stringify(s,null,2);
 const names=Object.keys(s.profiles||{}); document.getElementById('actions').innerHTML =
 names.map(n=>`<button onclick="acquire('${n}')">Acquire ${n}</button><button onclick="lockp('${n}')">Lock ${n}</button>`).join('')+
 '<button onclick="freegpu()">Free GPU</button>';
}
async function acquire(n){await api('/api/acquire/'+n,{method:'POST'}); refresh();}
async function lockp(n){await api('/api/lock/'+n,{method:'POST',body:JSON.stringify({ttl:'4h',reason:'dashboard'}),headers:{'content-type':'application/json'}}); refresh();}
async function freegpu(){await api('/api/free',{method:'POST'}); refresh();}
setInterval(refresh,5000); refresh();
</script></body></html>"""
        self.send_response(200)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def send_events(self) -> None:
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.send_header("Cache-Control", "no-cache")
        self.send_header("Connection", "keep-alive")
        self.end_headers()
        q = self.broker.subscribe()
        try:
            while True:
                event = q.get(timeout=30)
                data = "data: " + json.dumps(event, sort_keys=True) + "\n\n"
                self.wfile.write(data.encode("utf-8"))
                self.wfile.flush()
        except Exception:
            self.broker.unsubscribe(q)

    def proxy(self, routed: tuple[Route, str], body: bytes | None = None) -> None:
        route, suffix = routed
        if self.headers.get("Upgrade", "").lower() == "websocket":
            self.send_json(
                501,
                {
                    "error": "websocket proxy is not enabled in the stdlib gateway",
                    "profile": route.profile,
                    "workaround": "use /api/acquire/{profile} first, then direct upstream websocket route until websocket gateway is installed",
                },
            )
            return
        try:
            self.broker.acquire(route.profile, f"proxy {self.path}")
            with self.broker.request_context(route.profile):
                self._proxy_after_acquire(route, suffix, body)
        except BrokerError as exc:
            self.send_json(
                503,
                {"error": str(exc), "phase": exc.phase, "profile": exc.profile, "retry_after_seconds": exc.retry_after},
                {"Retry-After": str(exc.retry_after)},
            )
        except Exception as exc:
            self.broker.log("proxy_error", path=self.path, error=str(exc))
            self.send_json(502, {"error": str(exc), "profile": route.profile})

    def _proxy_after_acquire(self, route: Route, suffix: str, body: bytes | None) -> None:
        method = self.command
        url = route.upstream + suffix
        headers = {
            key: value
            for key, value in self.headers.items()
            if key.lower() not in HOP_BY_HOP_HEADERS and key.lower() != "host"
        }
        timeout = httpx.Timeout(connect=30, read=1800, write=1800, pool=30)
        with httpx.Client(timeout=timeout, follow_redirects=False) as client:
            with client.stream(method, url, headers=headers, content=body if body is not None else self.read_body()) as resp:
                self.send_response(resp.status_code)
                for key, value in filter_proxy_response_headers(resp.headers).items():
                    # BaseHTTPRequestHandler emits Server/Date in send_response().
                    # Forwarding upstream copies creates duplicate headers that
                    # aiohttp-based OpenAI clients reject.
                    self.send_header(key, value)
                self.send_header("X-GPU-Broker-Profile", route.profile)
                self.send_header("Connection", "close")
                self.end_headers()
                if self.command != "HEAD":
                    try:
                        for chunk in resp.iter_bytes():
                            if chunk:
                                self.wfile.write(chunk)
                                self.wfile.flush()
                    except (BrokenPipeError, ConnectionResetError):
                        self.broker.log("client_disconnected", path=self.path, profile=route.profile)
                self.close_connection = True


def parse_bind(value: str) -> tuple[str, int]:
    host, port = value.rsplit(":", 1)
    return host, int(port)


def run_server(config_path: str) -> None:
    config = Config(config_path)
    broker = Broker(config)
    BrokerHandler.broker = broker
    server = ThreadingHTTPServer(parse_bind(config.control_bind), BrokerHandler)
    server.timeout = 1
    extra_server = None
    if config.lan_bind and config.lan_bind != config.control_bind:
        extra_server = ThreadingHTTPServer(parse_bind(config.lan_bind), BrokerHandler)
        thread = threading.Thread(target=extra_server.serve_forever, name="gpu-broker-lan", daemon=True)
        thread.start()
    broker.reconcile()

    def stop(_signum, _frame):
        broker.shutdown.set()
        threading.Thread(target=server.shutdown, name="gpu-broker-shutdown", daemon=True).start()
        if extra_server:
            threading.Thread(target=extra_server.shutdown, name="gpu-broker-lan-shutdown", daemon=True).start()

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    broker.log("server_start", control_bind=config.control_bind, lan_bind=config.lan_bind)
    server.serve_forever()


def validate_config(config_path: str) -> None:
    config = Config(config_path)
    print(json.dumps({"ok": True, "profiles": sorted(config.profiles), "routes": [r.prefix for r in config.routes]}, indent=2))


def main() -> None:
    parser = argparse.ArgumentParser(description="GPU workload broker")
    parser.add_argument("--config", default=DEFAULT_CONFIG)
    parser.add_argument("--validate", action="store_true")
    args = parser.parse_args()
    if args.validate:
        validate_config(args.config)
    else:
        run_server(args.config)


if __name__ == "__main__":
    main()
