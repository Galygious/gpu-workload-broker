from __future__ import annotations

from pathlib import Path

import pytest
import yaml

from gpu_broker.broker import Broker, Config, StateStore, filter_proxy_response_headers, parse_duration


def write_config(tmp_path: Path, data: dict) -> Path:
    path = tmp_path / "config.yaml"
    data.setdefault("broker", {})
    data["broker"].setdefault("state_db", str(tmp_path / "state.sqlite"))
    data["broker"].setdefault("log_file", str(tmp_path / "broker.jsonl"))
    data["broker"].setdefault("idle_scan_seconds", 3600)
    path.write_text(yaml.safe_dump(data), encoding="utf-8")
    return path


def test_parse_duration_units() -> None:
    assert parse_duration(None, 7) == 7
    assert parse_duration("10s") == 10
    assert parse_duration("2 min") == 120
    assert parse_duration("1.5h") == 5400
    assert parse_duration(42) == 42


def test_config_parses_profiles_routes_and_validates_conflicts(tmp_path: Path) -> None:
    path = write_config(
        tmp_path,
        {
            "profiles": {
                "a": {"conflicts": ["b"], "idle_timeout_off": "5m"},
                "b": {"upstream": "http://127.0.0.1:9000"},
            },
            "routes": [{"prefix": "/proxy/a", "profile": "a", "upstream": "http://127.0.0.1:8000"}],
        },
    )

    config = Config(str(path))

    assert config.profiles["a"].conflicts == ["b"]
    assert config.profiles["a"].idle_timeout_off == 300
    assert config.routes[0].prefix == "/proxy/a"


def test_config_rejects_unknown_route_profile(tmp_path: Path) -> None:
    path = write_config(
        tmp_path,
        {
            "profiles": {"a": {}},
            "routes": [{"prefix": "/proxy/missing", "profile": "missing", "upstream": "http://127.0.0.1:1"}],
        },
    )

    with pytest.raises(ValueError, match="unknown profile"):
        Config(str(path))


def test_route_prefix_matching_uses_longest_prefix(tmp_path: Path) -> None:
    path = write_config(
        tmp_path,
        {
            "profiles": {
                "base": {"upstream": "http://127.0.0.1:8000"},
                "chat": {"upstream": "http://127.0.0.1:8001"},
            },
            "routes": [
                {"prefix": "/proxy/llm", "profile": "base"},
                {"prefix": "/proxy/llm/v1/chat", "profile": "chat"},
            ],
        },
    )
    broker = Broker(Config(str(path)))
    try:
        route, suffix = broker.route_for_path("/proxy/llm/v1/chat/completions?stream=true")
        assert route.profile == "chat"
        assert suffix == "/completions?stream=true"
        assert broker.route_for_path("/proxy/llmish") is None
    finally:
        broker.shutdown.set()


def test_conflicting_profile_acquire_stops_current_profile(tmp_path: Path) -> None:
    path = write_config(
        tmp_path,
        {
            "profiles": {
                "a": {"conflicts": ["b"]},
                "b": {"conflicts": ["a"]},
            },
        },
    )
    broker = Broker(Config(str(path)))
    try:
        broker.current_profile = "a"
        broker.state.set("current_profile", "a")

        result = broker.acquire("b")

        assert result["profile"] == "b"
        assert result["ready"] is True
        assert broker.current_profile == "b"
        phases = [item["phase"] for item in broker.state.transitions(10)]
        assert "stopped" in phases
        assert "ready" in phases
    finally:
        broker.shutdown.set()


def test_filter_proxy_response_headers_removes_hop_by_hop_server_and_date() -> None:
    headers = {
        "Content-Type": "application/json",
        "Server": "upstream",
        "Date": "today",
        "Connection": "keep-alive",
        "X-Request-Id": "abc",
    }

    assert filter_proxy_response_headers(headers) == {
        "Content-Type": "application/json",
        "X-Request-Id": "abc",
    }


def test_state_store_basics(tmp_path: Path) -> None:
    store = StateStore(str(tmp_path / "state.sqlite"))

    store.set("current_profile", "llm")
    store.put_lock("llm", "test", None)
    store.add_transition("ready", "llm", {"health": "ok"})

    assert store.get("current_profile") == "llm"
    assert store.locks()["llm"]["reason"] == "test"
    assert store.transitions(1)[0]["phase"] == "ready"

    store.delete("current_profile")
    store.delete_lock("llm")
    assert store.get("current_profile") is None
    assert store.locks() == {}
