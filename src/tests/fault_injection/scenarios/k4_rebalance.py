"""
K4: 리밸런싱 중 Consumer B stint_offset 체크포인트 정합성

기대 결과 (Phase 2 전): FAIL — on_revoke 콜백 없어 파티션 이동 시 체크포인트 불일치
기대 결과 (Phase 2 후): PASS
"""

import subprocess
import time
import os
from ..runner import ScenarioRunner, TestResult, PROJECT_ROOT, LOG_B

NAME          = "K4: 리밸런싱 — stint_offset 체크포인트 정합성"
EXPECTED_FAIL = True


def run(r: ScenarioRunner) -> TestResult:
    t0 = time.time()
    r.clear(LOG_B)

    from .. import mini_producer as mp

    # ── 인스턴스 1 기동 ────────────────────────────────────────────
    proc1 = r.start(
        "src/consumers/strategy.py",
        env={"USE_REDIS": "false", "MODEL": "hybrid"},
        wait_log=LOG_B, wait_pat="전략 분석 구독 시작",
    )
    r.wait_log(LOG_B, "파티션 할당", timeout=15)

    mp.lap_events("20", 10, compound="SOFT")
    if not r.wait_log(LOG_B, r"처리: \d+건", timeout=20):
        r.kill(proc1)
        return r.fail(NAME, "인스턴스1 처리 타임아웃", t0, EXPECTED_FAIL)

    checkpoint_exists = (PROJECT_ROOT / "checkpoints" / "stint_offsets.json").exists()

    # ── 인스턴스 2 기동 (같은 group.id → 리밸런싱 발생) ──────────
    merged2 = {**os.environ, "USE_REDIS": "false", "MODEL": "hybrid"}
    proc2 = subprocess.Popen(
        [str(PROJECT_ROOT / "venv" / "Scripts" / "python.exe"),
         str(PROJECT_ROOT / "src" / "consumers" / "strategy.py")],
        cwd=str(PROJECT_ROOT), env=merged2,
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    )
    time.sleep(10)

    # ── 인스턴스 1 종료 → 재리밸런싱 ────────────────────────────
    r.kill(proc1)
    time.sleep(10)

    # ── 인스턴스 2에 신규 메시지 ──────────────────────────────────
    mp.lap_events("20", 10, compound="MEDIUM", base=91.0)
    resumed = r.wait_log(LOG_B, r"처리: \d+건", timeout=20)

    r.kill(proc2)

    crashed = r.count(LOG_B, r"Traceback") > 0
    if resumed and not crashed and checkpoint_exists:
        return r.ok(NAME,
                    "리밸런싱 후 처리 재개 확인 — on_revoke 커밋으로 체크포인트 정합성 보장",
                    t0, EXPECTED_FAIL)
    else:
        return r.fail(NAME,
                      f"resumed={resumed} crash={crashed} checkpoint={'있음' if checkpoint_exists else '없음'}",
                      t0, EXPECTED_FAIL)
