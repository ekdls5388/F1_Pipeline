"""
FastTrack F1 Kafka Producer v4
- event_builder.py에서 events 로드
- Kafka로 타임스탬프 기반 재생

실행:
  python event_builder.py  # 최초 1회 또는 데이터 변경 시
  python producer.py       # 재생 (캐시 있으면 빠름)

배속 조정 (환경변수):
  $env:SPEED = "50"; python producer.py   # 50배속
  $env:SPEED = "20"; python producer.py   # 20배속
  SPEED=10 python producer.py             # 10배속 (Linux/Mac)

캐시 초기화:
  rm data/events.pkl
"""

import json
import time
import pickle
import os
import logging
from confluent_kafka import Producer
from event_builder import load_or_build

# ── 설정 ──────────────────────────────────────────────────────
BOOTSTRAP_SERVERS = "localhost:29092,localhost:29093,localhost:29094"
SPEED_MULTIPLIER  = int(os.environ.get("SPEED", 10))   # 환경변수로 배속 조정
EVENTS_FILE       = "./data/events.pkl"
DLQ_FILE          = "logs/producer_dlq.jsonl"   # 전송 실패 메시지 보관

producer = Producer({
    "bootstrap.servers": BOOTSTRAP_SERVERS,
    "linger.ms": 50,
    "batch.size": 16384,
    "compression.type": "lz4"
})

def delivery_report(err, msg):
    if not err:
        return
    log.error(f"[Producer] 전송 실패: topic={msg.topic()} key={msg.key()} err={err}")
    try:
        with open(DLQ_FILE, "a", encoding="utf-8") as f:
            import json as _json
            f.write(_json.dumps({
                "ts":    time.time(),
                "topic": msg.topic(),
                "key":   msg.key().decode() if msg.key() else None,
                "value": msg.value().decode("utf-8") if msg.value() else None,
                "error": str(err),
            }) + "\n")
    except OSError:
        pass  # DLQ 쓰기 실패는 무시 — 로그로 충분

def produce(topic, key, value):
    value["_produced_at"] = time.time()
    producer.produce(
        topic=topic,
        key=str(key),
        value=json.dumps(value),
        callback=delivery_report
    )
    producer.poll(0)

# ── 로깅 ───────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format= "%(asctime)s %(message)s",
    handlers=[
        logging.FileHandler("logs/producer.log", encoding="utf-8"),
        logging.StreamHandler()
    ]
)
log = logging.getLogger(__name__)


# ── 이벤트 로드 ───────────────────────────────────────────────
events = load_or_build()

# ── 통계 + ts_offset 사전 계산 (시뮬레이션 시계 시작 전에 모두 끝냄) ──
# 이유: 루프 안에서 datetime 빼기 연산(800K회)을 하면 느리고,
#       log.info(파일 I/O) 이후에 replay_start를 찍으면 파일 쓰기
#       지연이 "레이스 0초" 기준점에 섞임.
by_topic = {}
for e in events:
    by_topic[e["topic"]] = by_topic.get(e["topic"], 0) + 1

duration = (events[-1]["ts"] - events[0]["ts"]).total_seconds()

# 핫루프에서 datetime 연산을 없애기 위해 float 오프셋으로 사전 변환
first_ts = events[0]["ts"]
for e in events:
    e["ts_offset"] = (e["ts"] - first_ts).total_seconds()

# 로그는 ts_offset 계산 후에 (파일 I/O가 시계에 영향 안 주도록)
log.info(f"\n총 이벤트: {len(events):,}건")
for t, c in by_topic.items():
    log.info(f"  {t:<15} {c:,}건")
log.info(f"재생 배속: {SPEED_MULTIPLIER}x  (SPEED 환경변수로 변경 가능)")
log.info(f"예상 소요 시간: {duration / SPEED_MULTIPLIER:.0f}초 ({duration / SPEED_MULTIPLIER / 60:.1f}분)")
log.info("ts_offset 사전 계산 완료. 재생 직전 시계 시작...")

# ── 재생 ──────────────────────────────────────────────────────
# replay_start = 모든 준비가 끝난 직후, 첫 produce() 직전에 찍음
# → 파일 로딩/계산/로그 I/O 지연이 "레이스 0초"에 섞이지 않음
sent   = 0
counts = {t: 0 for t in by_topic}
replay_start = time.time()   # ← 시뮬레이션 시계 시작 (여기가 레이스 0초)

for event in events:
    target_time = replay_start + (event["ts_offset"] / SPEED_MULTIPLIER)
    now         = time.time()
    if target_time > now:
        time.sleep(target_time - now)

    produce(event["topic"], event["key"], event["value"])
    counts[event["topic"]] += 1
    sent += 1

    if sent % 5000 == 0:
        wall = time.time() - replay_start
        rate = sent / wall
        log.info(f"  [{wall:>5.1f}s] {sent:,}건 | {rate:.0f}건/s | "
              + " ".join(f"{t[:3]}={c:,}" for t, c in counts.items()))

producer.flush()
log.info(f"\n✅ 완료: {sent:,}건")
for t, c in counts.items():
    log.info(f"  {t:<15} {c:,}건")
