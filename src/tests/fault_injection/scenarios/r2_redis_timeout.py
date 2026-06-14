"""
R2: Redis 과부하 시뮬레이션 — socket_timeout(0.1s) 초과 처리

기대 결과 (현재): PASS — TimeoutError skip 처리, Consumer 생존
"""

import time
from ..runner import ScenarioRunner, TestResult, LOG_B

NAME            = "R2: Redis 과부하(timeout) — skip 처리"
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

    mp.lap_events("40", 10, compound="SOFT")
    if not r.wait_log(LOG_B, r"처리: \d+건", timeout=20):
        r.kill(proc)
        return r.fail(NAME, "정상 처리 미확인 (Redis 연결 확인 필요)", t0, EXPECTED_FAIL)

    # ── Redis DEBUG SLEEP: socket_timeout=0.1s 초과 유도 ─────────
    for _ in range(3):
        r.docker_exec(REDIS_CONTAINER, "redis-cli", "DEBUG", "SLEEP", "0.5")
        time.sleep(0.2)

    mp.lap_events("40", 10, compound="MEDIUM", base=91.0)
    time.sleep(3)

    crashed        = r.count(LOG_B, r"Traceback") > 0
    timeout_logged = r.count(LOG_B, r"timeout skip|TimeoutError") > 0

    r.kill(proc)

    if not crashed:
        return r.ok(NAME, f"Redis timeout 후 생존 | timeout_log={timeout_logged}", t0, EXPECTED_FAIL)
    else:
        return r.fail(NAME, "Redis timeout 후 Consumer B 크래시", t0, EXPECTED_FAIL)
