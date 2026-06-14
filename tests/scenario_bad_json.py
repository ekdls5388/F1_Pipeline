"""
시나리오 C: 잘못된 JSON 페이로드 주입
- telemetry 토픽에 정상 메시지 + malformed 메시지 + 정상 메시지 순으로 발행
- Consumer A가 파싱 실패를 skip하고 계속 동작하는지 검증

검증 방법:
  python tests/scenario_bad_json.py
  → 완료 후 logs/consumer_a.log 에서 "파싱 실패 skip" 검색

기대 결과:
  - skip_parse > 0 로그 출력
  - 프로세스 종료 없이 다음 메시지 처리 계속
"""

import json
import time
import sys
import os

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from confluent_kafka import Producer

BOOTSTRAP = "localhost:29092,localhost:29093,localhost:29094"
TOPIC     = "telemetry"

GOOD_MSG = {
    "driver_number": "44",
    "speed": 310,
    "rpm": 11500,
    "throttle": 98,
    "brake": 0,
    "gear": 7,
    "drs": 1,
    "x": 1234.5,
    "y": 567.8,
    "distance": 4200.0,
    "lap_number": 3,
}

BAD_PAYLOADS = [
    b"not-json-at-all",
    b"{broken json",
    b'\xff\xfe invalid utf-8',
    b"",
    b"null",         # valid JSON but 결측 필드
]


def main():
    p = Producer({"bootstrap.servers": BOOTSTRAP})

    sent_good = 0
    sent_bad  = 0

    print(f"[scenario_bad_json] 토픽: {TOPIC}")
    print(f"[scenario_bad_json] 정상 5건 → 비정상 {len(BAD_PAYLOADS)}건 → 정상 5건 순으로 발행")

    # 정상 5건
    for i in range(5):
        msg = {**GOOD_MSG, "lap_number": i + 1, "_produced_at": time.time()}
        p.produce(TOPIC, key="44", value=json.dumps(msg))
        sent_good += 1

    p.poll(0)
    time.sleep(0.1)

    # 비정상 페이로드
    for bad in BAD_PAYLOADS:
        p.produce(TOPIC, key="44", value=bad)
        sent_bad += 1
        print(f"  [BAD] {bad[:40]}")

    p.poll(0)
    time.sleep(0.1)

    # 정상 5건 (컨슈머가 살아있으면 이것도 처리됨)
    for i in range(5, 10):
        msg = {**GOOD_MSG, "lap_number": i + 1, "_produced_at": time.time()}
        p.produce(TOPIC, key="44", value=json.dumps(msg))
        sent_good += 1

    p.flush()

    print(f"\n[scenario_bad_json] 완료")
    print(f"  발행: 정상={sent_good}건  비정상={sent_bad}건")
    print(f"  검증: logs/consumer_a.log 에서 '파싱 실패 skip' 확인")
    print(f"  기대: skip_parse={sent_bad}, 이후 정상 메시지도 처리됨")


if __name__ == "__main__":
    main()
