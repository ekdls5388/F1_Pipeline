"""
Consumer B - 전략 분석기
- lap_events 토픽 구독
- 타이어 열화율 계산 + 예상 피트 타이밍 → Redis / strategy_updates 토픽

에러 대응 원칙:
  - 죽어서는 안 됨 (모든 예외는 개별 메시지 skip으로 흡수)
  - 느려져서도 안 됨 (Redis 타임아웃은 skip, 재시도 없음)
  - 순서 정합성: 랩타임 기준 TIMEOUT_FRACTION % 초과 미수신 → 결측치 처리

실패 유형별 처리:
  JSON 파싱 실패  → 즉시 skip (잘못된 페이로드 재시도 의미 없음)
  Redis 타임아웃  → skip (최신성 > 정확성)
  Redis 연결 오류 → 재연결 1회 시도 후 skip (프로세스 유지)
  Kafka produce 실패 → poll 재시도 없이 로그만 (Consumer C는 캐시 fallback)
  랩데이터 장기 미수신 → 동적 타임아웃 후 결측치 처리, stint 상태 유지

크래시 복구:
  스틴트 시작 시 Kafka offset을 Redis(stint_offset:{driver})에 저장.
  재시작 시 해당 offset부터 lap_events를 재생(replay)해 lap_times를 재구축.
  피트인/아웃 시 Redis 체크포인트 삭제 (스틴트 초기화와 동기화).
"""

import json
import os
import sys
import time
import logging
import redis
import httpx
from confluent_kafka import Consumer, Producer, KafkaError

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", ".."))
from src.models.registry import get_model

# ── 설정 ──────────────────────────────────────────────────────
BOOTSTRAP_SERVERS  = "localhost:29092,localhost:29093,localhost:29094"
REDIS_HOST         = "localhost"
REDIS_PORT         = 6379
TOPIC              = "lap_events"
GROUP_ID           = "consumer-strategy"
DEG_THRESHOLD      = 0.3
PIT_STOP_LOSS      = 22.0
BATCH_SIZE         = 500
STRATEGY_TOPIC_OUT = "strategy_updates"

# USE_REDIS=false 로 설정하면 Grafana 출력용 Redis 쓰기를 모두 건너뜀.
# stint offset 체크포인트는 항상 로컬 파일 사용 (Redis 불필요).
USE_REDIS       = os.getenv("USE_REDIS", "true").lower() == "true"
CHECKPOINT_PATH = os.getenv("CHECKPOINT_PATH", "checkpoints/stint_offsets.json")

# USE_MODEL_SERVER=true 이면 FastAPI 모델 서버로 HTTP 요청, false 이면 in-process 호출
USE_MODEL_SERVER  = os.getenv("USE_MODEL_SERVER", "false").lower() == "true"
MODEL_SERVER_URL  = os.getenv("MODEL_SERVER_URL", "http://localhost:8000")

# 동적 랩 타임아웃
# timeout_wall = race_lap_time * TIMEOUT_FRACTION / SPEED
# 예: 90s 랩 + SPEED=50 → 90 * 0.20 / 50 = 0.36s
# 예: 90s 랩 + SPEED=1  → 90 * 0.20 / 1  = 18.0s
TIMEOUT_FRACTION   = 0.20
DEFAULT_LAP_TIME_S = 100.0     # 사전 랩타임 정보 없을 때 기본값
SPEED              = float(os.getenv("SPEED", "1"))

REDIS_SOCKET_TIMEOUT = 0.1

# ── 로깅 ───────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(message)s",
    handlers=[
        logging.FileHandler("logs/consumer_b.log", encoding="utf-8"),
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


def _on_assign(c, partitions):
    log.info(f"[B] 파티션 할당: {[p.partition for p in partitions]}")
    _restore_stint_states()


def _on_revoke(c, partitions):
    log.info(f"[B] 파티션 반환: {[p.partition for p in partitions]}")
    try:
        c.commit(asynchronous=False)
        log.info("[B] on_revoke commit 완료")
    except Exception as e:
        log.warning(f"[B] on_revoke commit 실패: {e}")


consumer.subscribe([TOPIC], on_assign=_on_assign, on_revoke=_on_revoke)

strategy_producer = Producer({
    "bootstrap.servers": BOOTSTRAP_SERVERS,
    "linger.ms":         5,
    "batch.size":        16384,
})


def make_redis() -> redis.Redis:
    return redis.Redis(
        host=REDIS_HOST, port=REDIS_PORT, decode_responses=True,
        socket_timeout=REDIS_SOCKET_TIMEOUT,
        socket_connect_timeout=2.0,
    )


r = make_redis()

model = get_model()
log_init = logging.getLogger(__name__)
log_init.info(f"[Consumer B] 모델 로드: {model.name}")
log_init.info(f"[Consumer B] predict 모드: {'HTTP → ' + MODEL_SERVER_URL if USE_MODEL_SERVER else 'in-process'}")

# ── HTTP 클라이언트 (커넥션 풀 재사용) ────────────────────────
_http_client: httpx.Client | None = None


def _get_http_client() -> httpx.Client:
    global _http_client
    if _http_client is None:
        _http_client = httpx.Client(base_url=MODEL_SERVER_URL, timeout=0.5)
    return _http_client


def _predict_via_server(lap_times: list[float], compound: str, tyre_life: int) -> float | None:
    try:
        resp = _get_http_client().post("/predict", json={
            "lap_times": lap_times,
            "compound": compound,
            "tyre_life": tyre_life,
        })
        resp.raise_for_status()
        return resp.json().get("deg_rate")
    except Exception as e:
        log.warning(f"[B] HTTP predict 실패, in-process fallback: {e}")
        return model.predict(lap_times, compound, tyre_life)

# ── 레이턴시 측정 ──────────────────────────────────────────────
latencies      = []
lag_buckets    = {"0-100ms": 0, "100ms-1s": 0, "1s-10s": 0, "10s-30s": 0, "30s+": 0}
model_latencies: list[float] = []   # model.predict 호출 시간(ms) — 모드별 오버헤드 비교용


def classify_lag(ms: float) -> str:
    if ms < 100:   return "0-100ms"
    if ms < 1000:  return "100ms-1s"
    if ms < 10000: return "1s-10s"
    if ms < 30000: return "10s-30s"
    return "30s+"


# ── 드라이버별 상태 ───────────────────────────────────────────
stint_state: dict[str, dict | None] = {}


# ── 스틴트 Kafka offset 체크포인트 (로컬 파일) ───────────────
def _load_checkpoints() -> dict:
    try:
        with open(CHECKPOINT_PATH, "r") as f:
            return json.load(f)
    except (FileNotFoundError, json.JSONDecodeError):
        return {}


def _write_checkpoints(data: dict) -> None:
    """atomic write: .tmp에 쓰고 rename해서 중간 크래시 시 파일 오염 방지."""
    try:
        os.makedirs(os.path.dirname(CHECKPOINT_PATH) or ".", exist_ok=True)
        tmp = CHECKPOINT_PATH + ".tmp"
        with open(tmp, "w") as f:
            json.dump(data, f)
        os.replace(tmp, CHECKPOINT_PATH)
    except Exception as e:
        log.warning(f"[B] checkpoint 저장 실패: {e}")


def _save_stint_offset(driver: str, partition: int, offset: int) -> None:
    data = _load_checkpoints()
    data[driver] = {"partition": partition, "offset": offset}
    _write_checkpoints(data)


def _clear_stint_offset(driver: str) -> None:
    data = _load_checkpoints()
    if driver in data:
        data.pop(driver)
        _write_checkpoints(data)


def _restore_stint_states() -> None:
    """
    재시작 시 로컬 파일 체크포인트 → Kafka replay → lap_times 재구축.
    committed offset까지만 재생해 미처리 메시지와 겹치지 않게 한다.
    """
    from confluent_kafka import TopicPartition as TP

    # 1. 로컬 파일에서 체크포인트 읽기
    checkpoints: dict[str, dict] = {}
    try:
        raw = _load_checkpoints()
        for driver, cp in raw.items():
            if "partition" in cp and "offset" in cp:
                checkpoints[driver] = {
                    "partition": int(cp["partition"]),
                    "offset":    int(cp["offset"]),
                }
    except Exception as e:
        log.warning(f"[B] stint_offset 읽기 실패, 복구 건너뜀: {e}")
        return

    if not checkpoints:
        log.info("[B] 복구할 stint_offset 없음 (정상 시작)")
        return

    log.info(f"[B] stint_state 복구 시작: drivers={list(checkpoints.keys())}")

    # 2. 메인 consumer group의 committed offset 조회 (재생 종료 지점)
    partitions_needed = list({cp["partition"] for cp in checkpoints.values()})
    committed_offsets: dict[int, int] = {}
    try:
        tps = [TP(TOPIC, p) for p in partitions_needed]
        for tp in consumer.committed(tps, timeout=5.0):
            if tp.offset is not None and tp.offset >= 0:
                committed_offsets[tp.partition] = tp.offset
    except Exception as e:
        log.warning(f"[B] committed offset 조회 실패: {e}")

    # 3. 임시 replay consumer (consumer group 불참, assign으로 직접 제어)
    replay_consumer = Consumer({
        "bootstrap.servers":  BOOTSTRAP_SERVERS,
        "group.id":           "__strategy-replay__",
        "auto.offset.reset":  "earliest",
        "enable.auto.commit": False,
    })

    try:
        # 파티션별 가장 이른 offset부터 assign
        part_min: dict[int, int] = {}
        for cp in checkpoints.values():
            p, o = cp["partition"], cp["offset"]
            part_min[p] = min(part_min.get(p, o), o)
        replay_consumer.assign([TP(TOPIC, p, o) for p, o in part_min.items()])

        driver_start_offset = {d: cp["offset"] for d, cp in checkpoints.items()}
        seen_laps: dict[str, set] = {d: set() for d in checkpoints}

        while True:
            msgs = replay_consumer.consume(num_messages=500, timeout=1.0)
            if not msgs:
                break

            for msg in msgs:
                if msg.error():
                    continue

                # committed offset 이후는 메인 루프가 처리할 영역 — 건너뜀
                end = committed_offsets.get(msg.partition(), 0)
                if end > 0 and msg.offset() >= end:
                    continue

                try:
                    data = json.loads(msg.value().decode("utf-8"))
                except Exception:
                    continue

                driver = str(data.get("driver_number", ""))
                if driver not in checkpoints:
                    continue
                if msg.offset() < driver_start_offset[driver]:
                    continue

                if data.get("pit_in") or data.get("pit_out"):
                    # 체크포인트 이후 피트가 있었으면 해당 스틴트는 이미 끝난 것
                    stint_state[driver] = None
                    seen_laps[driver] = set()
                    continue

                if not data.get("is_accurate", True):
                    continue

                lap_number = data.get("lap_number")
                lap_time_s = data.get("lap_time_s")
                if not lap_number or not lap_time_s:
                    continue

                lap_number = int(lap_number)
                lap_time_s = float(lap_time_s)

                if not stint_state.get(driver):
                    stint_state[driver] = {
                        "stint":           1,
                        "start_lap_time":  lap_time_s,
                        "start_lap":       lap_number,
                        "start_tyre_life": int(data.get("tyre_life") or 0),
                        "lap_times":       [],
                        "lap_numbers":     [],
                    }

                state = stint_state[driver]
                if lap_number not in seen_laps[driver]:
                    state["lap_times"].append(lap_time_s)
                    state["lap_numbers"].append(lap_number)
                    seen_laps[driver].add(lap_number)

    finally:
        replay_consumer.close()

    restored = [d for d, s in stint_state.items() if s and s.get("lap_times")]
    total_laps = sum(len(s["lap_times"]) for s in stint_state.values() if s)
    log.info(f"[B] stint_state 복구 완료: drivers={restored}, total_laps={total_laps}")

# 동적 타임아웃용 추적
last_lap_received:  dict[str, float] = {}   # driver → wall-clock 수신 시각
expected_lap_time:  dict[str, float] = {}   # driver → race 랩타임(초)


def get_lap_timeout(driver: str) -> float:
    """랩타임의 TIMEOUT_FRACTION % 를 wall-clock 기준으로 변환"""
    race_lap_s = expected_lap_time.get(driver, DEFAULT_LAP_TIME_S)
    return race_lap_s * TIMEOUT_FRACTION / max(SPEED, 1.0)


def sweep_stale_drivers(now: float) -> None:
    """배치 시작마다 호출 — 타임아웃 초과 드라이버 결측치 처리"""
    for drv in list(last_lap_received.keys()):
        t = get_lap_timeout(drv)
        if now - last_lap_received[drv] > t:
            log.warning(
                f"[B] Lap timeout driver={drv} "
                f"(>{t:.3f}s wall-clock, SPEED={SPEED}x, "
                f"lap_est={expected_lap_time.get(drv, DEFAULT_LAP_TIME_S):.1f}s) "
                f"→ 결측치 처리, stint 상태 유지"
            )
            del last_lap_received[drv]
            # stint_state는 유지: 다음 랩 도착 시 gap이 생긴 채로 계속 계산


# ── 전략 계산 ─────────────────────────────────────────────────
def calc_degradation(
    driver: str,
    lap_time_s: float,
    lap_number: int,
    tyre_life: int,
    compound: str,
) -> tuple[float | None, float | None]:
    state = stint_state.get(driver)
    if not state:
        stint_state[driver] = {
            "stint":           1,
            "start_lap_time":  lap_time_s,
            "start_lap":       lap_number,
            "start_tyre_life": tyre_life,
            "lap_times":       [lap_time_s],
            "lap_numbers":     [lap_number],
        }
        base_mapping = {
            "driver_number": driver,
            "base_lap_time": lap_time_s,
            "base_compound": compound or "",
        }
        _redis_write(f"strategy:{driver}", base_mapping)
        _kafka_produce(str(driver), base_mapping)
        return None, None

    if lap_number not in state["lap_numbers"]:
        state["lap_times"].append(lap_time_s)
        state["lap_numbers"].append(lap_number)
    if len(state["lap_times"]) < 2:
        return None, None

    t0 = time.perf_counter()
    if USE_MODEL_SERVER:
        deg_rate = _predict_via_server(state["lap_times"], compound, tyre_life)
    else:
        deg_rate = model.predict(state["lap_times"], compound, tyre_life)
    model_ms = (time.perf_counter() - t0) * 1000
    model_latencies.append(model_ms)

    if processed % 10 == 0:
        mode = "HTTP" if USE_MODEL_SERVER else "in-process"
        log.debug(f"[B] model={model.name}({mode}) predict={model_ms:.2f}ms deg={deg_rate}")

    if deg_rate is None:
        return None, None

    pit_window = None
    if deg_rate > 0:
        laps_until_threshold = max(0, (DEG_THRESHOLD - deg_rate) / deg_rate)
        pit_window = tyre_life + laps_until_threshold

    return deg_rate, pit_window


def _redis_write(key: str, mapping: dict) -> bool:
    """Redis 쓰기 — USE_REDIS=false 시 skip. 타임아웃/연결 오류 시 False 반환."""
    if not USE_REDIS:
        return True
    global r
    try:
        r.hset(key, mapping=mapping)
        return True
    except redis.exceptions.TimeoutError:
        log.warning(f"[B] Redis timeout skip: key={key}")
        return False
    except redis.exceptions.ConnectionError as e:
        log.error(f"[B] Redis 연결 오류, 재연결 시도: {e}")
        try:
            r = make_redis()
        except Exception:
            pass
        return False


def _kafka_produce(key: str, value: dict) -> None:
    """strategy_updates 발행 — 실패 시 로그만 (Consumer C는 캐시 fallback)"""
    try:
        strategy_producer.produce(
            topic=STRATEGY_TOPIC_OUT,
            key=key,
            value=json.dumps(value),
        )
        strategy_producer.poll(0)
    except Exception as e:
        log.error(f"[B] Kafka produce 실패: {e}")


# ── 메인 루프 ─────────────────────────────────────────────────
log.info(f"[Consumer B] 전략 분석 구독 시작 | SPEED={SPEED}x | TIMEOUT={TIMEOUT_FRACTION*100:.0f}% of lap")
log.info(f"[Consumer B] Bootstrap: {BOOTSTRAP_SERVERS}")

processed  = 0
skip_parse = 0
skip_logic = 0
idle_start = None

try:
    while True:
        msgs = consumer.consume(num_messages=BATCH_SIZE, timeout=0.1)

        if not msgs:
            if idle_start is None:
                idle_start = time.time()
            if time.time() - idle_start >= 300.0:
                log.info("[Consumer B] 메시지 없음. 종료")
                log.info(f"[Consumer B] 최종 Lag 분포: {lag_buckets}")
                break
            continue
        idle_start = None

        # ── 배치 시작: 스테일 드라이버 스윕 ──────────────────
        sweep_stale_drivers(time.time())

        for msg in msgs:
            if msg.error():
                if msg.error().code() != KafkaError._PARTITION_EOF:
                    log.warning(f"[B] Kafka 에러: {msg.error()}")
                continue

            # ── JSON 파싱 ─────────────────────────────────────
            try:
                data = json.loads(msg.value().decode("utf-8"))
            except (json.JSONDecodeError, UnicodeDecodeError, ValueError) as e:
                skip_parse += 1
                log.warning(
                    f"[B] 파싱 실패 skip #{skip_parse} "
                    f"offset={msg.offset()}: {e}"
                )
                continue

            # ── 나머지 처리 — 예외 발생 시 skip (프로세스 유지) ─
            try:
                driver      = str(data["driver_number"])
                lap_time    = data.get("lap_time_s")
                lap_number  = data.get("lap_number")
                tyre_life   = data.get("tyre_life")
                compound    = data.get("compound")
                pit_in      = data.get("pit_in", False)
                pit_out     = data.get("pit_out", False)
                is_accurate = data.get("is_accurate", True)

                # 레이턴시 측정
                produced_at = data.get("_produced_at")
                if produced_at:
                    latency_ms = (time.time() - produced_at) * 1000
                    latencies.append(latency_ms / 1000)
                    lag_buckets[classify_lag(latency_ms)] += 1

                if not lap_time or not tyre_life:
                    continue

                # ── 랩 수신 기록 (타임아웃 기준) ─────────────
                last_lap_received[driver] = time.time()
                if lap_time > 0:
                    expected_lap_time[driver] = float(lap_time)

                # ── 피트인/아웃 → 스틴트 리셋 ────────────────
                if pit_in:
                    stint_state[driver] = None
                    _clear_stint_offset(driver)
                    log.info(
                        f"  [PIT IN] driver:{driver} lap={lap_number} "
                        f"compound={compound} tyre_life={tyre_life}"
                    )
                if pit_out:
                    stint_state[driver] = None
                    _clear_stint_offset(driver)

                mapping = {
                    "compound":   compound or "",
                    "tyre_life":  tyre_life,
                    "lap_time_s": lap_time,
                    "fresh_tyre": int(data.get("fresh_tyre") or 0),
                    "pit_in":     int(pit_in),
                    "pit_out":    int(pit_out),
                    "updated_at": time.time(),
                    "lap_number": lap_number,
                }

                if not is_accurate:
                    _redis_write(f"strategy:{driver}", mapping)
                    processed += 1
                    continue

                was_new_stint = not stint_state.get(driver)
                deg_rate, pit_window = calc_degradation(
                    driver, float(lap_time), int(lap_number), int(tyre_life), compound
                )
                if was_new_stint and stint_state.get(driver):
                    _save_stint_offset(driver, msg.partition(), msg.offset())

                if deg_rate is not None:
                    mapping["deg_rate"]   = deg_rate
                    mapping["pit_window"] = pit_window or 0
                    mapping["pit_alert"]  = int(deg_rate > DEG_THRESHOLD)
                    if deg_rate > DEG_THRESHOLD:
                        log.info(
                            f"  [PIT ALERT] driver:{driver} "
                            f"deg_rate={deg_rate:.3f}s/lap compound={compound}"
                        )

                _redis_write(f"strategy:{driver}", mapping)
                publish_data = {**mapping, "driver_number": driver}
                state = stint_state.get(driver)
                if state and "start_lap_time" in state:
                    publish_data["base_lap_time"] = state["start_lap_time"]
                _kafka_produce(str(driver), publish_data)

                processed += 1

                if processed % 10 == 0:
                    lag_avg = (
                        f"lag_avg={sum(latencies)/len(latencies)*1000:.1f}ms"
                        if latencies else "lag=측정중"
                    )
                    log.info(
                        f"[B] 처리: {processed}건 driver:{driver} "
                        f"lap={lap_number} "
                        f"{'deg='+str(round(deg_rate,3)) if deg_rate else 'deg=계산중'} "
                        f"| {lag_avg}"
                    )
                if processed % 100 == 0:
                    log.info(f"[B] Lag 분포: {lag_buckets}")
                    if model_latencies:
                        n   = len(model_latencies)
                        avg = sum(model_latencies) / n
                        p99 = sorted(model_latencies)[int(n * 0.99)]
                        mode = "HTTP" if USE_MODEL_SERVER else "in-process"
                        log.info(
                            f"[B] Model latency ({mode}): "
                            f"avg={avg:.2f}ms p99={p99:.2f}ms n={n}"
                        )

            except Exception as e:
                skip_logic += 1
                log.error(
                    f"[B] 처리 중 예외 skip #{skip_logic} "
                    f"driver={data.get('driver_number')} lap={data.get('lap_number')}: {e}"
                )

        # ── 50건마다 commit — 매 배치(1~2건짜리) commit 오버헤드 제거
        # 크래시 시 최대 50건 재처리 (stint 체크포인트로 중복 제거됨)
        if processed % 50 == 0 and processed > 0:
            try:
                consumer.commit(asynchronous=False)
            except Exception as e:
                log.warning(f"[B] commit 실패: {e}")

except KeyboardInterrupt:
    log.info(
        f"[B] 종료. 처리={processed} "
        f"skip_parse={skip_parse} skip_logic={skip_logic}"
    )
    log.info(f"[B] 최종 Lag 분포: {lag_buckets}")
finally:
    if _http_client is not None:
        _http_client.close()
    strategy_producer.flush()
    consumer.close()
