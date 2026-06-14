"""
K1: 브로커 1개 다운 — 파티션 리밸런싱 후 파이프라인 유지

기대 결과 (현재): PASS — 리밸런싱 후 메시지 처리 재개 확인
"""

import time
from ..runner import ScenarioRunner, TestResult, LOG_B

NAME          = "K1: 브로커 1개(kafka-1) 다운 — 리밸런싱 후 처리 유지"
EXPECTED_FAIL = False
KAFKA1        = "fasttrack-kafka-1"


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

    # ── 정상 처리 확인 (10건으로 처리 로그 보장) ───────────────────
    mp.lap_events("5", 10, compound="SOFT")
    if not r.wait_log(LOG_B, r"처리: \d+건", timeout=20):
        r.kill(proc)
        return r.fail(NAME, "브로커 다운 전 정상 처리 미확인", t0, EXPECTED_FAIL)

    # ── kafka-1 다운 ───────────────────────────────────────────────
    r.docker_stop(KAFKA1)
    time.sleep(15)

    # ── 리밸런싱 후 신규 메시지 처리 확인 ────────────────────────
    mp.lap_events("5", 10, compound="MEDIUM", base=91.0)
    resumed = r.wait_log(LOG_B, r"처리: \d+건", timeout=30)

    r.docker_start(KAFKA1)
    time.sleep(5)
    r.kill(proc)

    crashed = r.count(LOG_B, r"Traceback|Exception.*fatal") > 0
    if resumed and not crashed:
        kafka_errors = r.count(LOG_B, r"Kafka 에러|broker transport failure")
        return r.ok(NAME, f"리밸런싱 후 처리 재개 확인 (Kafka 에러={kafka_errors}건)", t0, EXPECTED_FAIL)
    else:
        return r.fail(NAME, f"resumed={resumed} crash={crashed}", t0, EXPECTED_FAIL)
