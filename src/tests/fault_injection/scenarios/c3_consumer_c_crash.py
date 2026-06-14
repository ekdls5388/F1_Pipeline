"""
C3: Consumer C SIGKILL — positions_state / strategy_cache 복구

기대 결과 (Phase 2 전): FAIL
기대 결과 (Phase 2 후): PASS — Redis + strategy_updates replay로 복구
"""

import time
from ..runner import ScenarioRunner, TestResult, LOG_C

NAME          = "C3: Consumer C SIGKILL — positions_state/strategy_cache 복구"
EXPECTED_FAIL = False


def run(r: ScenarioRunner) -> TestResult:
    t0 = time.time()
    r.clear(LOG_C)

    from .. import mini_producer as mp

    # ── Consumer C 시작 ───────────────────────────────────────────
    proc = r.start(
        "src/consumers/gap_monitor.py",
        env={"USE_REDIS": "true"},
        wait_log=LOG_C, wait_pat="갭 모니터 구독 시작",
    )
    time.sleep(2)  # 파티션 할당 대기

    # ── 상태 세팅 → 정상 처리 확인 ────────────────────────────────
    mp.positions({"1": 2, "2": 1})
    mp.strategy_update("1", deg_rate=0.15, lap_time=91.5, base=90.0,
                        compound="SOFT", tyre_life=5, lap_number=5)
    mp.strategy_update("2", deg_rate=0.10, lap_time=91.0, base=90.5,
                        compound="MEDIUM", tyre_life=8, lap_number=5)
    time.sleep(1)

    # 20건 intervals → processed%20==0 에서 "optimal_pit" 로그 발화
    for _ in range(20):
        mp.intervals("1", interval=1.2)
    time.sleep(3)

    has_calc = r.wait_log(LOG_C, r"optimal_pit|undercut", timeout=15)
    if not has_calc:
        r.kill(proc)
        return r.fail(NAME, "정상 상태에서 피트 계산 미확인 — 선행 조건 불충족", t0, EXPECTED_FAIL)

    # ── SIGKILL ────────────────────────────────────────────────────
    r.kill(proc)
    time.sleep(0.5)

    # ── 재시작 ────────────────────────────────────────────────────
    r.clear(LOG_C)
    proc2 = r.start(
        "src/consumers/gap_monitor.py",
        env={"USE_REDIS": "true"},
        wait_log=LOG_C, wait_pat="갭 모니터 구독 시작",
    )

    # 복구 로그 대기
    positions_ok  = r.wait_log(LOG_C, r"positions_state 복구|positions.*명", timeout=20)
    strategy_ok   = r.wait_log(LOG_C, r"strategy_cache 복구", timeout=20)

    # 복구 후 intervals 처리 확인
    for _ in range(20):
        mp.intervals("1", interval=1.2)
    time.sleep(3)
    calc_after = r.count(LOG_C, r"optimal_pit") > 0

    r.kill(proc2)

    if positions_ok and strategy_ok and calc_after:
        return r.ok(NAME,
                    f"재시작 후 복구 완료 | positions={positions_ok} strategy={strategy_ok} calc={calc_after}",
                    t0, EXPECTED_FAIL)
    else:
        return r.fail(NAME,
                      f"positions={positions_ok} strategy={strategy_ok} calc_after={calc_after}",
                      t0, EXPECTED_FAIL)
