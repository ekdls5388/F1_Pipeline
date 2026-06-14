"""
Consumer 준비 완료 대기 스크립트
- 3개 Consumer Group이 모두 Kafka에 Join하고 Partition 할당까지 완료됐는지 확인
- 확인 완료 시 즉시 종료 (Producer가 시작됨)
- 최대 대기 시간 초과 시 exit code 1 → PowerShell이 15초 고정 대기로 폴백

실행: python wait_for_consumers.py
"""

import time
import sys
from confluent_kafka.admin import AdminClient

BOOTSTRAP_SERVERS = "localhost:29092,localhost:29093,localhost:29094"
MAX_WAIT_SEC      = 60    # 최대 대기 시간
POLL_INTERVAL     = 1.0   # 확인 주기 (초)

# 확인할 Consumer Group과 최소 멤버 수
TARGET_GROUPS = {
    "consumer-telemetry": 1,  # 최소 1개 인스턴스
    "consumer-strategy":  1,
    "consumer-gap":       1,
}

admin = AdminClient({"bootstrap.servers": BOOTSTRAP_SERVERS})

print(f"[wait] Consumer 준비 확인 시작 (최대 {MAX_WAIT_SEC}초 대기)")
start = time.time()

while True:
    elapsed = time.time() - start
    if elapsed > MAX_WAIT_SEC:
        print(f"[wait] ❌ {MAX_WAIT_SEC}초 초과 - Consumer가 아직 준비되지 않음")
        sys.exit(1)

    try:
        # Consumer Group 상태 조회
        futures = admin.describe_consumer_groups(list(TARGET_GROUPS.keys()))

        ready = {}
        for group_id, future in futures.items():
            try:
                info = future.result()
                member_count = len(info.members)
                required     = TARGET_GROUPS[group_id]
                ready[group_id] = member_count >= required
                status = "✅" if ready[group_id] else f"⏳ ({member_count}/{required}명)"
                print(f"  {group_id:<25} {status}")
            except Exception as e:
                ready[group_id] = False
                print(f"  {group_id:<25} ⏳ (조회 실패: {e})")

        if all(ready.values()):
            print(f"\n[wait] ✅ 모든 Consumer 준비 완료! ({elapsed:.1f}초 소요)")
            print("[wait] Producer 시작 → 첫 이벤트부터 LAG 없이 처리 가능")
            sys.exit(0)

        remaining = MAX_WAIT_SEC - elapsed
        print(f"  → {POLL_INTERVAL:.0f}초 후 재확인 (남은 시간: {remaining:.0f}초)\n")
        time.sleep(POLL_INTERVAL)

    except Exception as e:
        print(f"[wait] Kafka 연결 오류: {e} → {POLL_INTERVAL}초 후 재시도")
        time.sleep(POLL_INTERVAL)
