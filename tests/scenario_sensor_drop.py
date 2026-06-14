"""
시나리오 A+E: 특정 드라이버 센서 신호 단절 → Strategy Consumer 동적 타임아웃 검증

흐름:
  1. 모든 드라이버 3랩 정상 발행
  2. DROPPED_DRIVER 신호 단절 (lap_events 미발행)
     나머지 드라이버는 계속 발행
  3. 타임아웃 경과 후 Consumer B가 결측치 처리 로그 출력 확인
  4. DROPPED_DRIVER 신호 복귀 → 정상 처리 재개 확인

실행:
  $env:SPEED = "10"; python tests/scenario_sensor_drop.py

검증:
  logs/consumer_b.log 에서 "Lap timeout driver=1" 검색
  → 타임아웃 후 "결측치 처리" 로그 + 이후 정상 처리 재개
"""

import json
import os
import random
import time
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from confluent_kafka import Producer

BOOTSTRAP      = "localhost:29092,localhost:29093,localhost:29094"
LAP_EVENTS     = "lap_events"
SPEED          = float(os.getenv("SPEED", "1"))

DROPPED_DRIVER = "1"
ALL_DRIVERS    = ["1", "44", "16", "11", "55"]
LAP_TIME_S     = 90.0          # 레이스 랩타임 (초)
LAP_INTERVAL   = LAP_TIME_S / SPEED    # wall-clock 랩 간격

# 타임아웃 계산 (strategy.py와 동일 공식)
TIMEOUT_FRACTION = 0.20
TIMEOUT_WALL     = LAP_TIME_S * TIMEOUT_FRACTION / SPEED

DROP_START_LAP   = 4    # 이 랩부터 DROPPED_DRIVER 신호 없음
DROP_END_LAP     = 8    # 이 랩부터 복귀
TOTAL_LAPS       = 12


def make_lap_event(driver: str, lap_num: int) -> dict:
    noise = random.uniform(-1.5, 1.5)
    return {
        "driver_number": driver,
        "lap_number":    lap_num,
        "lap_time_s":    round(LAP_TIME_S + noise + lap_num * 0.05, 3),
        "tyre_life":     lap_num,
        "compound":      "MEDIUM",
        "pit_in":        False,
        "pit_out":       False,
        "is_accurate":   True,
        "_produced_at":  time.time(),
    }


def main():
    p = Producer({"bootstrap.servers": BOOTSTRAP})

    print(f"[scenario_sensor_drop] SPEED={SPEED}x")
    print(f"[scenario_sensor_drop] 랩 간격: {LAP_INTERVAL:.2f}s | 타임아웃: {TIMEOUT_WALL:.3f}s")
    print(f"[scenario_sensor_drop] 드라이버 {DROPPED_DRIVER}: {DROP_START_LAP}~{DROP_END_LAP-1}랩 신호 단절")
    print()

    for lap in range(1, TOTAL_LAPS + 1):
        lap_start = time.time()

        for driver in ALL_DRIVERS:
            if DROP_START_LAP <= lap < DROP_END_LAP and driver == DROPPED_DRIVER:
                print(f"  [LAP {lap:2d}] driver={driver} *** 신호 단절 (미발행) ***")
                continue

            event = make_lap_event(driver, lap)
            p.produce(LAP_EVENTS, key=driver, value=json.dumps(event))
            status = "복귀" if lap == DROP_END_LAP and driver == DROPPED_DRIVER else "정상"
            print(f"  [LAP {lap:2d}] driver={driver} lap_time={event['lap_time_s']:.2f}s [{status}]")

        p.flush()

        elapsed  = time.time() - lap_start
        to_sleep = max(0.0, LAP_INTERVAL - elapsed)
        if to_sleep > 0:
            time.sleep(to_sleep)

    print()
    print(f"[scenario_sensor_drop] 완료")
    print(f"  검증: logs/consumer_b.log 에서 다음 항목 확인")
    print(f"    1. 'Lap timeout driver={DROPPED_DRIVER}' — 결측치 처리 로그")
    print(f"    2. 이후 드라이버 {DROPPED_DRIVER} 정상 처리 재개 로그")
    print(f"    3. Consumer B 프로세스 미종료 확인")


if __name__ == "__main__":
    main()
