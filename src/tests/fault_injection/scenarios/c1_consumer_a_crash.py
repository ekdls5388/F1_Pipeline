"""
C1: Consumer A SIGKILL — dw_buffer 유실

현재 구조: dw_buffer(최대 2,000건)를 인메모리에 유지하다 조건 충족 시 CSV flush.
           SIGKILL 시 finally 블록 미실행 → 버퍼 내 데이터 유실.
           enable.auto.commit=True → 커밋 후 재시작 시 해당 메시지 재수신 불가.

기대 결과 (Phase 2 전): FAIL — 재시작 후 CSV 행 = 0
기대 결과 (Phase 2 후): PASS — manual commit으로 미커밋 메시지 재수신 → CSV 복구
"""

import time
from pathlib import Path
from ..runner import ScenarioRunner, TestResult, DW_DIR, LOG_A

NAME          = "C1: Consumer A SIGKILL — dw_buffer 유실"
EXPECTED_FAIL = False


def run(r: ScenarioRunner) -> TestResult:
    t0 = time.time()

    # ── 준비: CSV + 로그 초기화 ──────────────────────────────────
    for f in DW_DIR.glob("telemetry_*.csv"):
        f.unlink(missing_ok=True)
    r.clear(LOG_A)

    # ── Consumer A 시작 ──────────────────────────────────────────
    proc = r.start(
        "src/consumers/telemetry.py",
        env={"USE_REDIS": "false"},
        wait_log=LOG_A, wait_pat="구독 시작",
    )

    # ── 500건 전송 (DW_FLUSH_SIZE=2000 미달, flush 발생 안 함) ───
    from .. import mini_producer as mp
    mp.telemetry("99", 500)
    time.sleep(2)  # 처리 완료 대기 (auto.commit 5s 이내, DW flush 10s 이내)

    rows_before = r.csv_row_count()

    # ── SIGKILL (finally 미실행 → buffer 유실) ───────────────────
    r.kill(proc)
    time.sleep(0.5)

    rows_after_kill = r.csv_row_count()

    # ── 재시작 ────────────────────────────────────────────────────
    # auto.commit이 안 됐다면 재수신 → CSV 복구 가능
    # auto.commit이 됐다면 재수신 불가 → CSV 0행 유지
    r.clear(LOG_A)
    proc2 = r.start(
        "src/consumers/telemetry.py",
        env={"USE_REDIS": "false"},
        wait_log=LOG_A, wait_pat="구독 시작",
    )
    time.sleep(12)  # DW flush 인터벌(10s) 대기
    r.kill(proc2)

    rows_after_restart = r.csv_row_count()

    detail = (
        f"kill 전 CSV={rows_before}행 | "
        f"kill 직후={rows_after_kill}행 | "
        f"재시작 후={rows_after_restart}행 (목표: ≥500행)"
    )
    passed = rows_after_restart >= 500
    return (r.ok if passed else r.fail)(NAME, detail, t0, EXPECTED_FAIL)
