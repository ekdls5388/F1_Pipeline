"""
M1: JSON 파싱 실패 — skip 처리 후 계속

기대 결과 (현재): PASS — 파싱 실패 후 정상 메시지 처리 계속
"""

import time
from ..runner import ScenarioRunner, TestResult, LOG_B

NAME          = "M1: JSON 파싱 실패 — skip & continue"
EXPECTED_FAIL = False


def run(r: ScenarioRunner) -> TestResult:
    t0 = time.time()
    r.clear(LOG_B)

    from .. import mini_producer as mp

    proc = r.start(
        "src/consumers/strategy.py",
        env={"USE_REDIS": "false", "MODEL": "hybrid"},
        wait_log=LOG_B, wait_pat="전략 분석 구독 시작",
    )
    r.wait_log(LOG_B, "파티션 할당", timeout=15)

    # ── 정상 5건 → 파싱 실패 5건 → 정상 5건 (합계 10건 정상) ────
    mp.lap_events("50", 5, compound="SOFT")
    time.sleep(0.5)

    for _ in range(5):
        mp.bad_json("lap_events")

    mp.lap_events("50", 5, compound="SOFT", base=91.0)
    time.sleep(3)

    r.kill(proc)

    skip_count = r.count(LOG_B, r"파싱 실패 skip")
    processed  = r.count(LOG_B, r"처리: \d+건")
    crashed    = r.count(LOG_B, r"Traceback") > 0

    if skip_count >= 5 and processed > 0 and not crashed:
        return r.ok(NAME, f"파싱 실패 skip={skip_count}건 | 처리 로그={processed}회", t0, EXPECTED_FAIL)
    else:
        return r.fail(NAME, f"skip={skip_count} processed={processed} crash={crashed}", t0, EXPECTED_FAIL)
