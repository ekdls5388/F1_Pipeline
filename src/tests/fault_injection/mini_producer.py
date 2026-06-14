"""
테스트용 경량 Kafka 프로듀서.
실제 레이스 데이터 없이 시나리오별 메시지를 직접 생성.
"""

import json
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent.parent.parent))
from confluent_kafka import Producer

BOOTSTRAP = "localhost:29092,localhost:29093,localhost:29094"

_prod: Producer | None = None


def _get() -> Producer:
    global _prod
    if _prod is None:
        _prod = Producer({"bootstrap.servers": BOOTSTRAP, "linger.ms": 0})
    return _prod


def _send(topic: str, key: str, payload: dict) -> None:
    payload.setdefault("_produced_at", time.time())
    _get().produce(topic=topic, key=str(key), value=json.dumps(payload))
    _get().poll(0)


def flush() -> None:
    _get().flush()


# ── 토픽별 전송 함수 ──────────────────────────────────────────

def lap_events(driver: str, n: int, compound: str = "SOFT",
               base: float = 90.0, deg: float = 0.1) -> None:
    for i in range(n):
        _send("lap_events", driver, {
            "driver_number": driver,
            "lap_number":    i + 1,
            "lap_time_s":    base + deg * i,
            "tyre_life":     i + 1,
            "compound":      compound,
            "is_accurate":   True,
            "pit_in":        False,
            "pit_out":       False,
            "fresh_tyre":    1 if i == 0 else 0,
        })
    flush()


def telemetry(driver: str, n: int) -> None:
    for i in range(n):
        _send("telemetry", driver, {
            "driver_number": driver,
            "speed":         200 + i % 80,
            "rpm":           10500,
            "throttle":      0.9,
            "brake":         0,
            "gear":          7,
            "drs":           1,
            "x":             float(i * 5),
            "y":             0.0,
            "distance":      float(i * 5),
            "lap_number":    1,
        })
    flush()


def positions(mapping: dict) -> None:
    """mapping: {driver_number: position}"""
    for driver, pos in mapping.items():
        _send("positions", str(driver), {
            "driver_number": str(driver),
            "position":      pos,
        })
    flush()


def position_with_ts(driver: str, pos: int, produced_at: float) -> None:
    """순서 역전 테스트용 — 타임스탬프 직접 지정."""
    _get().produce(
        topic="positions", key=str(driver),
        value=json.dumps({
            "driver_number": driver,
            "position":      pos,
            "_produced_at":  produced_at,
        }),
    )
    flush()


def intervals(driver: str, interval: float, gap: float = 5.0) -> None:
    _send("intervals", str(driver), {
        "driver_number":    str(driver),
        "interval":         interval,
        "gap_to_leader_s":  gap,
        "lapped":           False,
    })
    flush()


def strategy_update(driver: str, deg_rate: float, lap_time: float,
                    base: float, compound: str = "SOFT",
                    tyre_life: int = 5, lap_number: int = 5) -> None:
    _send("strategy_updates", str(driver), {
        "driver_number":  str(driver),
        "deg_rate":       deg_rate,
        "lap_time_s":     lap_time,
        "base_lap_time":  base,
        "compound":       compound,
        "tyre_life":      tyre_life,
        "lap_number":     lap_number,
        "pit_in":         0,
        "pit_out":        0,
    })
    flush()


def bad_json(topic: str) -> None:
    """파싱 불가 메시지 전송 (M1 시나리오용)."""
    _get().produce(topic=topic, key="bad_key", value=b"{ broken : json !!!")
    flush()
