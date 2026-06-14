"""
Kafka 토픽 초기화 + 생성 스크립트
- 기존 토픽 삭제 후 재생성
실행: python setup_topics.py
"""

import time
from confluent_kafka.admin import AdminClient, NewTopic

BOOTSTRAP_SERVERS = "localhost:29092,localhost:29093,localhost:29094"

# replication_factor=3: 브로커 3개 클러스터, 1개 다운 시에도 데이터 유지
# strategy_updates: Consumer B → C 전달 전용. log compaction으로 cold start 시
#   드라이버별 최신 상태만 재생. key=driver_number 필수.
TOPICS = [
    NewTopic("telemetry",    num_partitions=20, replication_factor=3),
    NewTopic("lap_events",   num_partitions=20, replication_factor=3),
    NewTopic("intervals",    num_partitions=20, replication_factor=3),
    NewTopic("race_control", num_partitions=1,  replication_factor=3),
    NewTopic("positions",    num_partitions=20, replication_factor=3),
    NewTopic("strategy_updates", num_partitions=20, replication_factor=3,
             config={
                 "cleanup.policy":             "compact",
                 "min.cleanable.dirty.ratio":  "0.01",
                 "segment.ms":                 "10000",
             }),
]
TOPIC_NAMES = [t.topic for t in TOPICS]

admin = AdminClient({"bootstrap.servers": BOOTSTRAP_SERVERS})

# ── 1. 기존 토픽 삭제 ─────────────────────────────────────────
existing = list(admin.list_topics(timeout=5).topics.keys())
to_delete = [t for t in TOPIC_NAMES if t in existing]

if to_delete:
    print(f"삭제할 토픽: {to_delete}")
    results = admin.delete_topics(to_delete, operation_timeout=30)
    for topic, future in results.items():
        try:
            future.result()
            print(f"  🗑️  삭제 완료: {topic}")
        except Exception as e:
            print(f"  ❌ 삭제 실패: {topic} ({e})")
    print("삭제 반영 대기 중...")
    time.sleep(3)
else:
    print("삭제할 기존 토픽 없음")

# ── 2. 토픽 재생성 ────────────────────────────────────────────
print("\n토픽 생성 중...")
results = admin.create_topics(TOPICS)
for topic, future in results.items():
    try:
        future.result()
        print(f"  ✅ 생성 완료: {topic}")
    except Exception as e:
        print(f"  ❌ 생성 실패: {topic} ({e})")

# ── 3. 확인 ───────────────────────────────────────────────────
print("\n현재 토픽 목록:")
topics = admin.list_topics(timeout=5).topics
for name, meta in sorted(topics.items()):
    if name in TOPIC_NAMES:
        print(f"  {name:<20} 파티션={len(meta.partitions)}개")
