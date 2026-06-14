"""
Consumer C - 갭 모니터
- intervals 토픽 구독
- 드라이버 간 간격 추적
- 언더컷 윈도우 감지
- Redis에 갭 지표 저장
- Redis 읽기/계산/쓰기 레이턴시 세분화 측정
- Kafka → Consumer Lag 분포 측정

실행: python consumer_gap.py
"""

import json
import os
import time
import numpy as np
import redis
import logging
from confluent_kafka import Consumer, KafkaError

# ── 설정 ──────────────────────────────────────────────────────
BOOTSTRAP_SERVERS = "localhost:29092,localhost:29093,localhost:29094"
REDIS_HOST        = "localhost"
REDIS_PORT        = 6379
USE_REDIS         = os.getenv("USE_REDIS", "true").lower() == "true"
TOPICS             = ["intervals", "positions", "strategy_updates"]
GROUP_ID          = "consumer-gap"
PIT_STOP_TIME     = 22.0   # 피트스탑 시간 손실 (초)
TOTAL_LAPS        = 66     # 추후 자동화 필요
BATCH_SIZE        = 500    # consume() 1회에 가져올 최대 메시지 수

# ── 로깅 ───────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format= "%(asctime)s %(message)s",
    handlers=[
        logging.FileHandler("logs/consumer_c.log", encoding="utf-8"),
        logging.StreamHandler()
    ]
)
log = logging.getLogger(__name__)


# ── 초기화 ────────────────────────────────────────────────────
consumer = Consumer({
    "bootstrap.servers":    BOOTSTRAP_SERVERS,
    "group.id":             GROUP_ID,
    "auto.offset.reset":    "earliest",
    "enable.auto.commit":   False,
    "session.timeout.ms":   "6000",
    "heartbeat.interval.ms": "2000",
})

positions_state = {}
# Consumer B가 strategy_updates 토픽에 publish한 최신 전략 데이터를 캐싱.
# Redis hgetall 2×~2.5ms → dict lookup ~0.001ms
strategy_cache = {}

consumer.subscribe(TOPICS)

r = redis.Redis(
    host=REDIS_HOST, port=REDIS_PORT, decode_responses=True,
    socket_timeout=0.1,
    socket_connect_timeout=2.0,
)


# ── C3: 재시작 시 상태 복구 ──────────────────────────────────────
def _restore_strategy_cache() -> None:
    """strategy_updates 토픽을 replay해 strategy_cache 재구축.
    subscribe() 대신 assign()으로 파티션 직접 지정 — rebalance 지연으로
    인한 empty poll 소진 문제 방지."""
    from confluent_kafka import Consumer as _C, TopicPartition as TP
    from confluent_kafka.admin import AdminClient
    replay = _C({
        "bootstrap.servers":  BOOTSTRAP_SERVERS,
        "group.id":           "__gap-strategy-restore__",
        "auto.offset.reset":  "earliest",
        "enable.auto.commit": False,
    })
    try:
        try:
            adm = AdminClient({"bootstrap.servers": BOOTSTRAP_SERVERS})
            md  = adm.list_topics(topic="strategy_updates", timeout=5)
            parts = list(md.topics["strategy_updates"].partitions.keys())
        except Exception:
            parts = [0]
        replay.assign([TP("strategy_updates", p, 0) for p in parts])

        empty = 0
        while empty < 3:
            msgs = replay.consume(num_messages=200, timeout=1.0)
            if not msgs:
                empty += 1
                continue
            empty = 0
            for msg in msgs:
                if msg.error():
                    continue
                try:
                    data   = json.loads(msg.value().decode("utf-8"))
                    driver = str(data.get("driver_number", ""))
                    if driver:
                        strategy_cache[driver] = data
                except Exception:
                    continue
        log.info(f"[C] strategy_cache 복구: {len(strategy_cache)}명")
    except Exception as e:
        log.warning(f"[C] strategy_cache 복구 실패: {e}")
    finally:
        replay.close()


def _restore_from_redis() -> None:
    # positions_state: Redis에서 복구 (Consumer C가 직접 씀)
    if USE_REDIS:
        try:
            for key in r.scan_iter("position:*"):
                data   = r.hgetall(key)
                driver = data.get("driver_number")
                pos    = data.get("position")
                ts     = float(data.get("produced_at", 0) or 0)
                if driver and pos:
                    positions_state[driver] = {"position": int(pos), "ts": ts}
            log.info(f"[C] positions_state 복구: {len(positions_state)}명")
        except Exception as e:
            log.warning(f"[C] positions Redis 복구 실패: {e}")
    else:
        log.info("[C] USE_REDIS=false — positions Redis 복구 건너뜀")

    # strategy_cache: strategy_updates 토픽 replay (Consumer B 없이도 독립 복구)
    _restore_strategy_cache()

# ── 레이턴시 측정용 ───────────────────────────────────────────
# Kafka → Consumer Lag
lag_buckets = {
    "0-100ms":  0,
    "100ms-1s": 0,
    "1s-10s":   0,
    "10s-30s":  0,
    "30s+":     0,
}

# Redis 레이턴시 (intervals 처리 경로만)
redis_read_times  = []   # ms
redis_write_times = []   # ms
calc_times        = []   # ms
total_times       = []   # ms (메시지 파싱 포함 전체)

def classify_lag(ms: float) -> str:
    if ms < 100:    return "0-100ms"
    if ms < 1000:   return "100ms-1s"
    if ms < 10000:  return "1s-10s"
    if ms < 30000:  return "10s-30s"
    return "30s+"

def report_redis_latency():
    """Redis 읽기/계산/쓰기 레이턴시 분석 리포트"""
    if not total_times:
        return

    def stats(lst):
        if not lst:
            return "n/a"
        avg = sum(lst) / len(lst)
        p99 = sorted(lst)[int(len(lst) * 0.99)]
        return f"avg={avg:.2f}ms p99={p99:.2f}ms"

    log.info(
        f"  [Redis 레이턴시 분석] n={len(total_times)}건\n"
        f"    전체 처리  : {stats(total_times)}\n"
        f"    Redis 읽기 : {stats(redis_read_times)}"
        f"  (strategy:driver x2)\n"
        f"    계산       : {stats(calc_times)}"
        f"  (undercut + optimal_pit)\n"
        f"    Redis 쓰기 : {stats(redis_write_times)}"
        f"  (gap:driver)\n"
        f"    Redis 비중 : {(sum(redis_read_times)+sum(redis_write_times))/max(sum(total_times),0.001)*100:.1f}%"
        f" vs 계산 비중 {sum(calc_times)/max(sum(total_times),0.001)*100:.1f}%"
    )
    # Redis 없이 메모리로 읽으면 약 0.001ms → 읽기 절감량 추정
    if redis_read_times:
        avg_read = sum(redis_read_times) / len(redis_read_times)
        log.info(
            f"    [추정] Redis 읽기를 메모리 dict로 대체 시 절감: "
            f"~{avg_read - 0.001:.2f}ms/건 "
            f"(구조 복잡도 증가가 진짜 비용)"
        )

# ── 언더컷 계산 함수 ────────────────────────
def calc_undercut(interval, my_lap, my_deg, my_base, rival_lap, rival_deg, remaining_laps):
    # 내가 피트인 하고 나오면, 매 랩마다 앞차보다 얼마나 빠른지 계산.
    total_gap = interval + PIT_STOP_TIME
    gap = total_gap

    for lap in range(1, remaining_laps + 1):
        my_pace = my_base + my_deg * lap
        rival_pace = rival_lap + rival_deg * lap

        gap -= rival_pace - my_pace

        if gap <= 0:
            return True, lap, True
    return False, remaining_laps, False

def calc_optimal_pit(my_lap, my_deg, my_base, remaining_laps, current_lap):
    """
    0 ~ remaining_laps 각 시나리오별 총 완주시간 계산
    가장 짧은 시나리오 = 최적 피트인 랩.

    등차수열 합 공식으로 O(N²) → numpy 벡터화:
      time_before(n) = n*my_lap + my_deg*n*(n-1)/2
      time_after(n)  = R*my_base + my_deg*R*(R-1)/2  (R = remaining_laps - n)
    """
    n = np.arange(0, remaining_laps + 1, dtype=np.float64)
    R = remaining_laps - n
    time_before = n * my_lap + my_deg * n * (n - 1) / 2
    time_after  = R * my_base + my_deg * R * (R - 1) / 2
    total       = time_before + PIT_STOP_TIME + time_after
    return int(current_lap + np.argmin(total))


# ── 메인 루프 ─────────────────────────────────────────────────
log.info(f"[Consumer C] 갭 모니터 구독 시작 → Redis HSET gap:{{number}}")
log.info(f"[Consumer C] Bootstrap: {BOOTSTRAP_SERVERS}")
_restore_from_redis()
log.info(f"[Consumer C] 배치: consume={BATCH_SIZE}건")
processed   = 0
batch_count = 0
idle_start  = None
idle_timeout = 300.0

try:
    while True:
        msgs = consumer.consume(num_messages=BATCH_SIZE, timeout=1.0)

        if not msgs:
            if idle_start is None:
                idle_start = time.time()
            if time.time() - idle_start >= idle_timeout:
                log.info("메시지 없음. Consumer C 종료")
                report_redis_latency()
                log.info(f"[Consumer C] 최종 Lag 분포: {lag_buckets}")
                break
            continue
        idle_start = None

        # strategy_updates를 먼저 처리 → 같은 배치 내 intervals가 최신 전략 캐시를 참조
        valid_msgs = []
        for m in msgs:
            if m.error():
                if m.error().code() != KafkaError._PARTITION_EOF:
                    log.info(f"❌ Kafka 에러: {m.error()}")
                continue
            valid_msgs.append(m)

        if not valid_msgs:
            continue

        batch_count += 1
        if batch_count % 10 == 1:   # 첫 배치 + 이후 10배치마다
            log.info(f"[Consumer C] 배치 #{batch_count} 수신: {len(valid_msgs)}건 "
                     f"(strategy={sum(1 for m in valid_msgs if m.topic()=='strategy_updates')} "
                     f"intervals={sum(1 for m in valid_msgs if m.topic()=='intervals')} "
                     f"positions={sum(1 for m in valid_msgs if m.topic()=='positions')}) "
                     f"| cache={len(strategy_cache)}드라이버")

        ordered_msgs = (
            [m for m in valid_msgs if m.topic() == "strategy_updates"] +
            [m for m in valid_msgs if m.topic() != "strategy_updates"]
        )
        skip_parse_c = 0
        skip_redis_c = 0
        for msg in ordered_msgs:
            msg_start = time.time()

            # ── JSON 파싱 ─────────────────────────────────────
            try:
                data = json.loads(msg.value().decode("utf-8"))
            except (json.JSONDecodeError, UnicodeDecodeError, ValueError) as e:
                skip_parse_c += 1
                log.warning(f"[C] 파싱 실패 skip offset={msg.offset()}: {e}")
                continue

            driver = data["driver_number"]
            topic  = msg.topic()

            # ── Kafka → Consumer 레이턴시 + Lag 분류 ──────────────
            produced_at = data.get("_produced_at")
            if produced_at:
                latency_ms = (time.time() - produced_at) * 1000
                lag_buckets[classify_lag(latency_ms)] += 1

            if topic == "strategy_updates":
                if driver in strategy_cache:
                    strategy_cache[driver].update(data)  # merge: base_lap_time 등 기존 필드 보존
                else:
                    strategy_cache[driver] = data
                continue

            elif topic == "positions":
                # M3: 타임스탬프 기반 순서 역전 방어 — 오래된 메시지 무시
                incoming_ts = produced_at or 0
                current     = positions_state.get(driver)
                if current is None or incoming_ts >= current["ts"]:
                    positions_state[driver] = {
                        "position": data["position"],
                        "ts":       incoming_ts,
                    }
                else:
                    log.debug(
                        f"[C] positions 순서 역전 무시: driver={driver} "
                        f"incoming_ts={incoming_ts:.3f} < current_ts={current['ts']:.3f}"
                    )
                if USE_REDIS:
                    r.hset(f"position:{driver}", mapping={
                        "position":      data["position"],
                        "driver_number": driver,
                        "produced_at":   incoming_ts,
                        "updated_at":    time.time(),
                    })
                    r.hset("leaderboard", mapping={
                        str(data["position"]): str(driver)
                    })
                continue

            elif topic == "intervals":

                if data.get("lapped"):
                    continue

                interval = data.get("interval")
                if interval is None:
                    continue

                _pos_entry = positions_state.get(driver)
                my_pos     = _pos_entry["position"] if _pos_entry else None
                rival      = next(
                    (d for d, e in positions_state.items() if e["position"] == my_pos - 1),
                    None
                ) if my_pos else None

                # ── 인메모리 캐시 읽기 (strategy_updates 토픽에서 수신한 최신 전략) ──
                redis_read_start = time.time()
                my_strategy    = strategy_cache.get(driver, {})
                rival_strategy = strategy_cache.get(rival, {}) if rival else {}
                redis_read_ms  = (time.time() - redis_read_start) * 1000

                my_deg  = float(my_strategy.get("deg_rate", 0) or 0)
                my_base = float(my_strategy.get("base_lap_time", 0) or 0)
                my_lap  = float(my_strategy.get("lap_time_s", 0) or 0)

                rival_deg = float(rival_strategy.get("deg_rate", 0) or 0)
                rival_lap = float(rival_strategy.get("lap_time_s", 0) or 0)

                if not my_base or not my_lap:
                    # 아직 Consumer B가 정보를 못 쓴 상태에서 접근하는 중. gap만 저장
                    # SCE 1: 레이스 시작 이후 첫 랩 완료전까지 -> 아직 안 써진 상태.
                    # SCE 2: 스틴트 전환 직후. 스틴트 이후 첫랩 완료까지 base_lap_time이 없음.
                    if USE_REDIS:
                        r.hset(f"gap:{driver}", mapping={
                            "interval":       interval or 0,
                            "gap_to_leader_s": data.get("gap_to_leader_s") or 0,
                            "rival_driver":   rival or 0,
                            "updated_at":     time.time(),
                        })
                    processed += 1
                    if processed % 20 == 0:
                        raw = strategy_cache.get(driver, {})
                        log.info(
                            f"[Consumer C] {processed:,}건 (전략미확보) "
                            f"driver={driver}(type={type(driver).__name__}) "
                            f"my_base={my_base} my_lap={my_lap} "
                            f"cache_keys={list(raw.keys())} "
                            f"| lag={lag_buckets}"
                        )
                    continue

                current_lap    = int(float(my_strategy.get("lap_number", 0) or 0))
                remaining_laps = max(1, TOTAL_LAPS - current_lap)

                # ── 계산 레이턴시 측정 ────────────────────────────
                calc_start = time.time()
                optimal_pit_lap = calc_optimal_pit(
                    my_lap, my_deg, my_base, remaining_laps, current_lap
                )
                optimal_pit_lap = min(optimal_pit_lap, TOTAL_LAPS)
                undercut_possible, laps_to_overtake, is_meaningful = calc_undercut(
                    interval, my_lap, my_deg, my_base,
                    rival_lap, rival_deg, remaining_laps
                )
                calc_ms = (time.time() - calc_start) * 1000

                if rival_deg > 0:
                    # 0.3 = 임계값 추정임.
                    # 실제로는 열화율이 매 랩 증가하지 않음. 선형적이지 않음.
                    # 고도화 필요.
                    laps_until_rival_pit = max(0, (0.3 - rival_deg) / rival_deg)
                    rival_expected_pit = current_lap + int(laps_until_rival_pit)
                else:
                    rival_expected_pit = TOTAL_LAPS

                # ── Redis 쓰기 레이턴시 측정 ──────────────────────
                mapping = {
                    "interval":           interval or 0,
                    "gap_to_leader_s":    data.get("gap_to_leader_s") or 0,
                    "rival_driver":       rival or 0,
                    "undercut_possible":  int(undercut_possible),
                    "laps_to_overtake":   laps_to_overtake,
                    "is_meaningful":      int(is_meaningful),
                    "rival_expected_pit": rival_expected_pit,
                    "optimal_pit_lap":    optimal_pit_lap,
                    "updated_at":         time.time(),
                }
                redis_write_start = time.time()
                if USE_REDIS:
                    try:
                        r.hset(f"gap:{driver}", mapping=mapping)
                    except (redis.exceptions.TimeoutError, redis.exceptions.ConnectionError) as e:
                        skip_redis_c += 1
                        log.warning(f"[C] Redis 쓰기 skip driver={driver}: {e}")
                        continue
                redis_write_ms = (time.time() - redis_write_start) * 1000

                # ── 전체 처리 시간 ────────────────────────────────
                total_ms = (time.time() - msg_start) * 1000

                # 레이턴시 누적
                redis_read_times.append(redis_read_ms)
                redis_write_times.append(redis_write_ms)
                calc_times.append(calc_ms)
                total_times.append(total_ms)

                processed += 1

                if processed % 20 == 0:
                    log.info(f"[Consumer C] {processed:,}건 | driver:{driver} "
                        f"interval={interval:.2f}s "
                        f"undercut={'✅' if undercut_possible else '❌'} "
                        f"laps_to_overtake={laps_to_overtake} "
                        f"optimal_pit={optimal_pit_lap}랩")
                    log.info(f"  [Consumer C] Lag 분포: {lag_buckets}")
                    report_redis_latency()
                    # 누적 초기화 (슬라이딩 윈도우)
                    redis_read_times.clear()
                    redis_write_times.clear()
                    calc_times.clear()
                    total_times.clear()

        # ── 배치 완료 후 manual commit (at-least-once 보장) ──────
        try:
            consumer.commit(asynchronous=False)
        except Exception as e:
            log.warning(f"[C] commit 실패: {e}")

except KeyboardInterrupt:
    log.info(f"\n[Consumer C] 종료. 총 처리: {processed:,}건")
    report_redis_latency()
    log.info(f"[Consumer C] 최종 Lag 분포: {lag_buckets}")
finally:
    consumer.close()
