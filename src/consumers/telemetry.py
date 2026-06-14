"""
Consumer A - 텔레메트리
- telemetry 토픽 구독
- DW 버퍼 → dw/live/ 에 CSV flush (전량 저장, best-effort)
- Redis HSET: 드라이버당 DOWNSAMPLE_N건마다 1건 (Grafana용)
- 에러 대응:
    JSON 파싱 실패 → skip & log (프로세스 유지)
    Redis 타임아웃  → skip & log
    Redis 연결 오류 → 1회 재연결 시도, 실패 시 skip
"""

import csv
import json
import os
import time
import threading
import redis
import logging
from datetime import datetime
from pathlib import Path
from confluent_kafka import Consumer, KafkaError

# ── 설정 ──────────────────────────────────────────────────────
BOOTSTRAP_SERVERS    = "localhost:29092,localhost:29093,localhost:29094"
REDIS_HOST           = "localhost"
REDIS_PORT           = 6379
TOPIC                = "telemetry"
GROUP_ID             = os.getenv("KAFKA_GROUP_ID", "consumer-telemetry")
AUTO_OFFSET_RESET    = os.getenv("AUTO_OFFSET_RESET", "earliest")
BATCH_SIZE           = 500

# 다운샘플링: 드라이버당 N건 수신마다 Redis 1건 write
# EPS가 아무리 높아도 Grafana는 1/N 밀도로만 받음
DOWNSAMPLE_N         = 5

# DW flush 조건: 버퍼 크기 OR 주기 중 먼저 도달하는 쪽
DW_FLUSH_SIZE        = 2_000
DW_FLUSH_INTERVAL_S  = 10.0

# Redis 소켓 타임아웃 — 초과 시 TimeoutError (skip)
REDIS_SOCKET_TIMEOUT = 0.15

BASE_DIR = Path(__file__).resolve().parent.parent.parent
DW_DIR   = BASE_DIR / "dw" / "live"
DW_DIR.mkdir(parents=True, exist_ok=True)

# ── 로깅 ───────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(message)s",
    handlers=[
        logging.FileHandler("logs/consumer_a.log", encoding="utf-8"),
        logging.StreamHandler()
    ]
)
log = logging.getLogger(__name__)

# ── Kafka 컨슈머 ──────────────────────────────────────────────
consumer = Consumer({
    "bootstrap.servers":    BOOTSTRAP_SERVERS,
    "group.id":             GROUP_ID,
    "auto.offset.reset":    AUTO_OFFSET_RESET,
    "enable.auto.commit":   False,
    "session.timeout.ms":   "6000",
    "heartbeat.interval.ms": "2000",
})
consumer.subscribe([TOPIC])


def make_redis() -> redis.Redis:
    return redis.Redis(
        host=REDIS_HOST, port=REDIS_PORT, decode_responses=True,
        socket_timeout=REDIS_SOCKET_TIMEOUT,
        socket_connect_timeout=2.0,
    )


r = make_redis()

# ── DW ────────────────────────────────────────────────────────
DW_COLS = [
    "ts", "driver_number", "speed", "rpm", "throttle",
    "brake", "gear", "drs", "x", "y", "distance", "lap_number",
]
dw_file   = DW_DIR / f"telemetry_{datetime.now().strftime('%Y%m%d_%H%M%S')}_{os.getpid()}.csv"
dw_fh     = open(dw_file, "w", newline="", encoding="utf-8")
dw_writer = csv.DictWriter(dw_fh, fieldnames=DW_COLS, extrasaction="ignore")
dw_writer.writeheader()

dw_buffer:     list[dict] = []   # main loop 활성 버퍼
last_dw_flush: float      = time.time()


def flush_dw(rows: list[dict]) -> None:
    if not rows:
        return
    try:
        dw_writer.writerows(rows)
        dw_fh.flush()
        log.info(f"[Consumer A] DW flush: {len(rows):,}건 → {dw_file.name}")
    except OSError as e:
        log.error(f"[Consumer A] DW flush 실패 (결측치 발생): {e}")


# ── Double buffer + async flush (back-pressure) ───────────────
# _flush_ready: SET = 스레드 준비됨(swap 가능). 초기값 SET.
# _flush_trigger: SET = 스레드 깨워서 flush 시작.
# _swap_and_flush()는 이전 flush가 끝날 때까지 대기(back-pressure).
# → flush가 느리면 메인 루프도 그만큼 늦춰짐.
# → 이것이 수평 확장의 근거: 인스턴스당 EPS가 낮을수록 대기 없음.
_flush_buf     = []
_flush_ready   = threading.Event()   # SET = 다음 swap 받을 수 있음
_flush_trigger = threading.Event()   # SET = flush 시작 신호
_worker_stop   = False
_needs_commit  = False               # flush 완료 → 메인 루프에서 commit 필요
_flush_ready.set()                   # 시작 시 준비 상태


def _flush_worker() -> None:
    # confluent_kafka Consumer는 thread-unsafe → commit은 메인 루프에서 수행.
    # flush_worker는 디스크 I/O만 담당하고 _needs_commit 플래그로 신호.
    global _needs_commit
    while True:
        _flush_trigger.wait()
        _flush_trigger.clear()
        if _worker_stop:
            break
        try:
            flush_dw(_flush_buf)
            _flush_buf.clear()
            _needs_commit = True   # 메인 루프에 commit 요청
        except Exception as e:
            log.error(f"[Consumer A] flush worker 오류: {e}")
        finally:
            _flush_ready.set()   # swap 가능 신호


_flush_thread = threading.Thread(target=_flush_worker, daemon=True)
_flush_thread.start()


def _swap_and_flush() -> None:
    """이전 flush 완료까지 대기(back-pressure) 후 O(1) swap → 스레드 기동."""
    global dw_buffer, _flush_buf
    _flush_ready.wait()              # 이전 flush 끝날 때까지 블로킹
    _flush_ready.clear()             # 슬롯 점유
    dw_buffer, _flush_buf = _flush_buf, dw_buffer
    _flush_trigger.set()             # 스레드 깨움


# ── 다운샘플링 카운터 ──────────────────────────────────────────
driver_msg_count: dict[str, int] = {}

# ── 레이턴시 측정 ──────────────────────────────────────────────
latencies   = []
lag_buckets = {"0-100ms": 0, "100ms-1s": 0, "1s-10s": 0, "10s-30s": 0, "30s+": 0}

# ── 배치 진단 (consume 호출당 비용 분해) ─────────────────────────
batch_stats = {
    "n_calls": 0, "n_empty": 0, "n_msgs": 0,
    "t_consume": 0.0, "t_loop": 0.0, "t_redis": 0.0, "t_dwswap": 0.0,
}
partition_counts: dict[int, int] = {}


def classify_lag(ms: float) -> str:
    if ms < 100:   return "0-100ms"
    if ms < 1000:  return "100ms-1s"
    if ms < 10000: return "1s-10s"
    if ms < 30000: return "10s-30s"
    return "30s+"


def report_stats() -> None:
    if not latencies:
        return
    avg = sum(latencies) / len(latencies)
    p99 = sorted(latencies)[int(len(latencies) * 0.99)]
    log.info(f"  [레이턴시] avg={avg*1000:.1f}ms p99={p99*1000:.1f}ms n={len(latencies)}")
    log.info(f"  [Lag 분포] {lag_buckets}")

    bs = batch_stats
    n_calls = bs["n_calls"] or 1
    avg_batch = bs["n_msgs"] / n_calls
    log.info(
        f"  [배치진단] calls={bs['n_calls']} empty={bs['n_empty']} "
        f"avg_batch={avg_batch:.1f} | "
        f"consume={bs['t_consume']*1000:.1f}ms loop={bs['t_loop']*1000:.1f}ms "
        f"redis={bs['t_redis']*1000:.1f}ms dwswap={bs['t_dwswap']*1000:.1f}ms"
    )
    log.info(f"  [파티션분포] {dict(sorted(partition_counts.items()))}")
    for k in bs:
        bs[k] = 0
    partition_counts.clear()


# ── 메인 루프 ─────────────────────────────────────────────────
log.info(f"[Consumer A] 텔레메트리 구독 시작")
log.info(f"[Consumer A] DW: {dw_file}")
log.info(f"[Consumer A] 다운샘플: 1/{DOWNSAMPLE_N}건 → Redis | flush: {DW_FLUSH_SIZE}건 or {DW_FLUSH_INTERVAL_S}s")

processed   = 0
skip_parse  = 0
skip_redis  = 0
idle_start  = None

try:
    while True:
        _t0 = time.perf_counter()
        msgs = consumer.consume(num_messages=BATCH_SIZE, timeout=1.0)
        _t1 = time.perf_counter()
        batch_stats["n_calls"]   += 1
        batch_stats["n_msgs"]    += len(msgs)
        batch_stats["t_consume"] += (_t1 - _t0)

        if not msgs:
            batch_stats["n_empty"] += 1
            if idle_start is None:
                idle_start = time.time()
            if time.time() - idle_start >= 300.0:
                log.info("[Consumer A] 메시지 없음. 종료")
                break
            # 메시지 없을 때도 flush 타이머 체크 (SIGKILL 후 재시작 시 복구 보장)
            now = time.time()
            if now - last_dw_flush >= DW_FLUSH_INTERVAL_S and dw_buffer:
                _swap_and_flush()
                last_dw_flush = now
            continue
        idle_start = None

        pipe       = r.pipeline()
        pipe_count = 0

        _t_loop0 = time.perf_counter()
        for msg in msgs:
            partition_counts[msg.partition()] = partition_counts.get(msg.partition(), 0) + 1
            # ── Kafka 에러 ────────────────────────────────────
            if msg.error():
                if msg.error().code() != KafkaError._PARTITION_EOF:
                    log.warning(f"[Consumer A] Kafka 에러: {msg.error()}")
                continue

            # ── JSON 파싱 (A/B 에러: 센서·프로듀서가 잘못된 페이로드 발행) ──
            try:
                data = json.loads(msg.value().decode("utf-8"))
            except (json.JSONDecodeError, UnicodeDecodeError, ValueError) as e:
                skip_parse += 1
                log.warning(
                    f"[Consumer A] 파싱 실패 skip #{skip_parse} "
                    f"offset={msg.offset()} partition={msg.partition()}: {e}"
                )
                continue

            driver      = str(data.get("driver_number", ""))
            produced_at = data.get("_produced_at")

            # ── 레이턴시 ──────────────────────────────────────
            if produced_at:
                latency = time.time() - produced_at
                latencies.append(latency)
                lag_buckets[classify_lag(latency * 1000)] += 1

            # ── DW 버퍼 (전량, 결측 컬럼은 빈 문자열) ─────────
            dw_buffer.append({
                "ts":            produced_at or time.time(),
                "driver_number": driver,
                "speed":         data.get("speed", ""),
                "rpm":           data.get("rpm", ""),
                "throttle":      data.get("throttle", ""),
                "brake":         int(data.get("brake") or 0),
                "gear":          data.get("gear", ""),
                "drs":           data.get("drs", ""),
                "x":             data.get("x", ""),
                "y":             data.get("y", ""),
                "distance":      data.get("distance", ""),
                "lap_number":    data.get("lap_number", ""),
            })

            # ── 다운샘플링 → Redis (Grafana용) ────────────────
            cnt = driver_msg_count.get(driver, 0) + 1
            driver_msg_count[driver] = cnt
            if cnt % DOWNSAMPLE_N == 0:
                pipe.hset(f"driver:{driver}", mapping={
                    "speed":      data.get("speed")    or 0,
                    "rpm":        data.get("rpm")      or 0,
                    "throttle":   data.get("throttle") or 0,
                    "brake":      int(data.get("brake") or 0),
                    "gear":       data.get("gear")     or 0,
                    "drs":        data.get("drs")      or 0,
                    "x":          data.get("x")        or 0,
                    "y":          data.get("y")        or 0,
                    "distance":   data.get("distance") or 0,
                    "lap_number": data.get("lap_number") or 0,
                    "updated_at": time.time(),
                })
                pipe_count += 1

            processed += 1
            if processed % 1000 == 0:
                log.info(
                    f"[Consumer A] 처리: {processed:,}건 "
                    f"skip_parse={skip_parse} skip_redis={skip_redis} "
                    f"dw_buf={len(dw_buffer)}"
                )
                report_stats()
                latencies.clear()

        _t_loop1 = time.perf_counter()
        batch_stats["t_loop"] += (_t_loop1 - _t_loop0)

        # ── Redis pipeline flush ───────────────────────────────
        if pipe_count > 0:
            _t_redis0 = time.perf_counter()
            try:
                pipe.execute()
            except redis.exceptions.TimeoutError:
                skip_redis += 1
                log.warning(f"[Consumer A] Redis timeout skip_redis={skip_redis}")
            except redis.exceptions.ConnectionError as e:
                skip_redis += 1
                log.error(f"[Consumer A] Redis 연결 오류, 재연결 시도: {e}")
                try:
                    r = make_redis()
                except Exception:
                    pass
            batch_stats["t_redis"] += (time.perf_counter() - _t_redis0)

        # ── DW flush (swap → 스레드에 위임) + commit (메인 스레드) ──
        now = time.time()
        if len(dw_buffer) >= DW_FLUSH_SIZE or (
            now - last_dw_flush >= DW_FLUSH_INTERVAL_S and dw_buffer
        ):
            _t_dw0 = time.perf_counter()
            _swap_and_flush()
            batch_stats["t_dwswap"] += (time.perf_counter() - _t_dw0)
            last_dw_flush = now

        # flush 완료 후 commit (Consumer thread-safe 보장: 메인 루프에서만 호출)
        if _needs_commit:
            try:
                consumer.commit(asynchronous=False)
            except Exception as e:
                log.warning(f"[Consumer A] commit 실패: {e}")
            _needs_commit = False

except KeyboardInterrupt:
    log.info(
        f"[Consumer A] 종료. 처리={processed:,} "
        f"skip_parse={skip_parse} skip_redis={skip_redis}"
    )
    report_stats()
    log.info(f"[Consumer A] 최종 Lag 분포: {lag_buckets}")
finally:
    # 진행 중인 flush 완료 대기 후 worker 종료
    _flush_ready.wait(timeout=5.0)
    _worker_stop = True
    _flush_trigger.set()   # 블로킹 중인 worker 깨워서 종료
    _flush_thread.join(timeout=5.0)
    # 아직 swap 안 된 잔여 버퍼 동기 flush
    if dw_buffer:
        flush_dw(dw_buffer)
        try:
            consumer.commit(asynchronous=False)
        except Exception:
            pass
    dw_fh.close()
    consumer.close()
