"""
시나리오 D: 고속 EPS — DW flush 및 다운샘플링 검증

- telemetry 토픽에 다수 메시지를 빠르게 발행
- Consumer A가
    a) DW 파일에 전량 저장하는지
    b) Redis에는 1/DOWNSAMPLE_N 만 쓰는지
  검증

실행:
  python tests/scenario_high_eps.py [메시지수=5000]

검증:
  1. dw/live/ 에 CSV 파일 생성 + 행 수 확인
  2. Redis: HGET driver:44 updated_at 값 확인
  3. logs/consumer_a.log 에서 'DW flush' 로그 확인
"""

import json
import time
import sys
import os

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from confluent_kafka import Producer

BOOTSTRAP   = "localhost:29092,localhost:29093,localhost:29094"
TOPIC       = "telemetry"
DRIVERS     = ["1", "44", "16", "11", "55", "14", "63", "4", "81", "18"]
MSG_COUNT   = int(sys.argv[1]) if len(sys.argv) > 1 else 5_000

BASE_MSG = {
    "speed": 305, "rpm": 11800, "throttle": 95,
    "brake": 0, "gear": 7, "drs": 1,
    "x": 1500.0, "y": 300.0, "distance": 3800.0, "lap_number": 5,
}


def main():
    p = Producer({
        "bootstrap.servers": BOOTSTRAP,
        "linger.ms": 5,
        "batch.size": 32768,
    })

    print(f"[scenario_high_eps] {MSG_COUNT:,}건 발행 시작 (드라이버 {len(DRIVERS)}명 로테이션)")
    t0 = time.time()

    for i in range(MSG_COUNT):
        driver = DRIVERS[i % len(DRIVERS)]
        msg = {
            **BASE_MSG,
            "driver_number": driver,
            "speed": 200 + (i % 160),
            "_produced_at": time.time(),
        }
        p.produce(TOPIC, key=driver, value=json.dumps(msg))
        if i % 1000 == 0:
            p.poll(0)

    p.flush()
    elapsed = time.time() - t0
    eps     = MSG_COUNT / elapsed

    print(f"[scenario_high_eps] 완료: {MSG_COUNT:,}건 / {elapsed:.2f}s = {eps:.0f} EPS")
    print()
    print("검증 항목:")
    print("  1. dw/live/*.csv 행 수 ≈ MSG_COUNT (Consumer A DW flush 확인)")
    print("  2. Redis HGET driver:44 updated_at — 값 존재")
    print(f"  3. Redis write 건수 ≈ {MSG_COUNT // 5} (1/DOWNSAMPLE_N=5)")
    print("  4. logs/consumer_a.log 에서 'DW flush' + 'skip_parse=0' 확인")


if __name__ == "__main__":
    main()
