"""
C4/C5: enable.auto.commit 타이밍 — at-most-once 위험

현재 구조: enable.auto.commit=True + auto.commit.interval.ms=5000 (기본값)
           librdkafka는 consume() 호출 시 이전 배치 오프셋을 "저장"하고,
           5초마다 백그라운드에서 커밋. 커밋 후 크래시 → 재시작 시 해당 메시지 재수신 불가.

테스트 방식:
  1. N건 처리 후 6초 대기 (auto.commit 발화 보장)
  2. SIGKILL
  3. 재시작 후 새 랩 이벤트 발행
  4. 재시작 로그에서 N건 재처리가 없음을 확인 (커밋된 메시지는 재수신 안 됨)
  5. → 이는 정상이나, 커밋 직전 크래시 시 at-most-once 손실 발생 가능성을 내포

기대 결과 (Phase 2 전): FAIL — 커밋 시점 제어 불가, 손실 위험 존재
기대 결과 (Phase 2 후): PASS — manual commit으로 처리 완료 후 커밋 보장
"""

import time
from ..runner import ScenarioRunner, TestResult, LOG_B

NAME          = "C4/C5: auto.commit 타이밍 — at-most-once 손실 위험"
EXPECTED_FAIL = True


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

    # ── 1단계: 10건 처리 후 auto.commit 발화까지 대기 ────────────
    mp.lap_events("10", 10, compound="SOFT")
    processed_ok = r.wait_log(LOG_B, r"처리.*10건|lap=10", timeout=20)
    if not processed_ok:
        r.kill(proc)
        return r.fail(NAME, "1단계 처리 타임아웃", t0, EXPECTED_FAIL)

    time.sleep(6)  # auto.commit.interval.ms=5000 이상 대기 → 커밋 발화

    # ── 2단계: SIGKILL (커밋 직후) ───────────────────────────────
    r.kill(proc)
    time.sleep(0.5)

    # ── 3단계: 재시작 → 커밋된 10건은 재수신 안 됨 ───────────────
    r.clear(LOG_B)
    proc2 = r.start(
        "src/consumers/strategy.py",
        env={"USE_REDIS": "false", "MODEL": "hybrid"},
        wait_log=LOG_B, wait_pat="전략 분석 구독 시작",
    )

    # stint 복구가 있더라도 재처리 건수 0이어야 커밋이 됐다는 증거
    time.sleep(3)
    replayed = r.count(LOG_B, r"stint_state 복구 완료.*total_laps=[^0]")

    # ── 4단계: 추가 메시지 → 새 데이터는 처리되는지 확인 ─────────
    mp.lap_events("10", 3, compound="MEDIUM", base=91.0)
    new_processed = r.wait_log(LOG_B, r"처리.*3건|lap=3", timeout=15)
    r.kill(proc2)

    # 판정:
    # - 재시작 후 auto.commit된 10건이 replay되면 manual commit처럼 동작 (PASS)
    # - replay 없으면 커밋 타이밍에 따라 손실 가능 (FAIL, 구조적 위험 존재)
    if replayed:
        detail = "재시작 후 stint replay 확인 — 이번 실행에서 at-least-once 동작"
        return r.ok(NAME, detail, t0, EXPECTED_FAIL)
    else:
        detail = (
            "재시작 후 커밋된 10건 미재생 — auto.commit이 이미 발화됨. "
            "크래시 타이밍에 따라 at-most-once 손실 위험 구조 확인. "
            f"신규 메시지 처리: {'OK' if new_processed else 'FAIL'}"
        )
        return r.fail(NAME, detail, t0, EXPECTED_FAIL)
