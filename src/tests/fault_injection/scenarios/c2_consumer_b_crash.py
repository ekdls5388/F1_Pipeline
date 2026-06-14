"""
C2: Consumer B SIGKILL — stint_state 복구

현재 구조: SIGKILL 시 _restore_stint_states()가 로컬 체크포인트(checkpoints/stint_offsets.json)
           + Kafka replay로 stint_state를 재구축.

기대 결과 (현재): PASS — 재시작 후 "stint_state 복구 완료" 로그 확인
"""

import time
from ..runner import ScenarioRunner, TestResult, LOG_B

NAME          = "C2: Consumer B SIGKILL — stint_state 복구"
EXPECTED_FAIL = False


def run(r: ScenarioRunner) -> TestResult:
    t0 = time.time()
    r.clear(LOG_B)

    from .. import mini_producer as mp

    # ── Consumer B 시작 ──────────────────────────────────────────
    proc = r.start(
        "src/consumers/strategy.py",
        env={"USE_REDIS": "false", "MODEL": "hybrid"},
        wait_log=LOG_B, wait_pat="전략 분석 구독 시작",
    )

    # on_assign 발화(파티션 할당) 대기 — 이후부터 메시지 수신 가능
    r.wait_log(LOG_B, "파티션 할당", timeout=15)

    # ── 10랩 전송 (처리: 10건 로그 발화 보장) ────────────────────
    mp.lap_events("1", 10, compound="SOFT")

    if not r.wait_log(LOG_B, r"처리: \d+건", timeout=20):
        r.kill(proc)
        return r.fail(NAME, "10건 처리 타임아웃 — Kafka 연결 확인 필요", t0, EXPECTED_FAIL)

    # ── SIGKILL ────────────────────────────────────────────────────
    r.kill(proc)
    time.sleep(0.5)

    # ── 재시작 ────────────────────────────────────────────────────
    r.clear(LOG_B)
    proc2 = r.start(
        "src/consumers/strategy.py",
        env={"USE_REDIS": "false", "MODEL": "hybrid"},
        wait_log=LOG_B, wait_pat="전략 분석 구독 시작",
    )

    recovered = r.wait_log(LOG_B, "stint_state 복구 완료|복구 완료", timeout=30)
    r.kill(proc2)

    if recovered:
        laps_lines = r.grep(LOG_B, r"total_laps=\d+")
        detail = f"복구 성공 | {laps_lines[-1].strip() if laps_lines else 'total_laps 확인 불가'}"
        return r.ok(NAME, detail, t0, EXPECTED_FAIL)
    else:
        return r.fail(NAME, "재시작 후 stint_state 복구 로그 없음", t0, EXPECTED_FAIL)
