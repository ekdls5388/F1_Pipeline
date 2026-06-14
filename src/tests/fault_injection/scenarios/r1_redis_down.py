"""
R1: Redis 완전 다운 — 파이프라인 생존

기대 결과 (현재): PASS — Redis 다운에도 Consumer B 크래시 없음
"""

import time
from ..runner import ScenarioRunner, TestResult, LOG_B

NAME            = "R1: Redis 완전 다운 — 파이프라인 생존"
EXPECTED_FAIL   = False
REDIS_CONTAINER = "fasttrack-redis"


def run(r: ScenarioRunner) -> TestResult:
    t0 = time.time()
    r.clear(LOG_B)

    from .. import mini_producer as mp

    proc = r.start(
        "src/consumers/strategy.py",
        env={"USE_REDIS": "true", "MODEL": "hybrid"},
        wait_log=LOG_B, wait_pat="전략 분석 구독 시작",
    )
    r.wait_log(LOG_B, "파티션 할당", timeout=15)

    mp.lap_events("30", 10, compound="SOFT")
    if not r.wait_log(LOG_B, r"처리: \d+건", timeout=20):
        r.kill(proc)
        return r.fail(NAME, "Redis 다운 전 정상 처리 미확인", t0, EXPECTED_FAIL)

    # ── Redis 다운 ────────────────────────────────────────────────
    r.docker_stop(REDIS_CONTAINER)
    time.sleep(2)

    mp.lap_events("30", 10, compound="MEDIUM", base=91.0)
    time.sleep(3)

    crashed   = r.count(LOG_B, r"Traceback|프로세스 종료") > 0
    redis_err = r.count(LOG_B, r"Redis.*오류|Redis.*연결|ConnectionError") > 0

    r.kill(proc)
    r.docker_start(REDIS_CONTAINER)
    time.sleep(3)

    if not crashed:
        return r.ok(NAME, f"Redis 다운에도 크래시 없음 | redis_err_log={redis_err}", t0, EXPECTED_FAIL)
    else:
        return r.fail(NAME, "Redis 다운 후 Consumer B 크래시 발생", t0, EXPECTED_FAIL)
