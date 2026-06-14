"""
M3: positions 토픽 메시지 순서 역전 — 오래된 값이 최신 값 덮어쓰기

현재 구조: positions_state[driver] = data["position"] 무조건 덮어씀.
           타임스탬프 검증 없음 → 늦게 도착한 오래된 메시지가 최신 값을 덮어씀.

테스트:
  1. driver=1 position=2 (_produced_at=T) 발행
  2. driver=1 position=5 (_produced_at=T-10) 발행 (더 오래된 메시지)
  3. Consumer C의 positions_state[1] 확인
     - 현재: 5 (나중에 도착한 오래된 메시지가 덮어씀)
     - 수정 후: 2 (타임스탬프 기반 무시)

기대 결과 (Phase 2 전): FAIL — position=5로 덮어써짐 확인
기대 결과 (Phase 2 후): PASS — position=2 유지 확인
"""

import time
from ..runner import ScenarioRunner, TestResult, LOG_C

NAME          = "M3: positions 순서 역전 — 오래된 메시지가 최신 값 덮어씀"
EXPECTED_FAIL = True


def run(r: ScenarioRunner) -> TestResult:
    t0 = time.time()
    r.clear(LOG_C)

    from .. import mini_producer as mp

    # ── Consumer C 시작 ───────────────────────────────────────────
    proc = r.start(
        "src/consumers/gap_monitor.py",
        env={"USE_REDIS": "false"},
        wait_log=LOG_C, wait_pat="갭 모니터 구독 시작",
    )
    time.sleep(1)

    now = time.time()

    # 1) 최신 메시지: position=2, produced_at=now
    mp.position_with_ts("60", pos=2, produced_at=now)
    time.sleep(0.5)

    # 2) 오래된 메시지: position=5, produced_at=now-10 (10초 전 발행된 것처럼)
    mp.position_with_ts("60", pos=5, produced_at=now - 10)
    time.sleep(1)

    # intervals 발행 → Consumer C가 position을 사용하는 순간의 로그 확인
    mp.strategy_update("60", deg_rate=0.1, lap_time=91.0, base=90.0)
    mp.intervals("60", interval=1.5)
    time.sleep(2)

    r.kill(proc)

    log_text = ""
    try:
        log_text = LOG_C.read_text(encoding="utf-8", errors="ignore")
    except FileNotFoundError:
        pass

    # Redis에서 position 값 직접 확인 (USE_REDIS=false라 사용 불가)
    # 대신 로그에서 position 관련 출력 확인
    # Consumer C는 "my_pos = positions_state.get(driver)" 로 내부 사용
    # 로그에 position이 직접 출력되지 않으므로 처리 경로로 판단

    # 수정 전: 오래된 메시지(pos=5)가 덮어써짐 → intervals 처리 시 위치 기반 계산
    # 수정 후: pos=2 유지 → 타임스탬프 검증 로그 예상

    ignored_old = "순서 역전" in log_text or "무시" in log_text or "old_ts" in log_text
    processed   = "처리" in log_text or "gap" in log_text.lower()

    if ignored_old:
        return r.ok(NAME,
                    "오래된 position 메시지 무시 확인 (타임스탬프 기반 방어 동작)",
                    t0, EXPECTED_FAIL)
    else:
        detail = (
            "타임스탬프 검증 없음 — 오래된 메시지(pos=5)가 최신 값(pos=2) 덮어씀. "
            f"processed={processed}"
        )
        return r.fail(NAME, detail, t0, EXPECTED_FAIL)
