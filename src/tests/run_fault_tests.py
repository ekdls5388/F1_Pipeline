"""
F1 파이프라인 장애 주입 테스트 실행기

실행:
  python src/tests/run_fault_tests.py              # 전체
  python src/tests/run_fault_tests.py c1 c2 r1     # 선택 실행

사전 조건:
  - Docker 실행 중 (Kafka 3개 + Redis)
  - Kafka 토픽 생성 완료 (setup_topics.py)
  - venv 활성화 또는 venv/Scripts/python.exe 사용
"""

import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent.parent))

from src.tests.fault_injection.runner import ScenarioRunner, TestResult
from src.tests.fault_injection.scenarios import (
    c1_consumer_a_crash,
    c2_consumer_b_crash,
    c3_consumer_c_crash,
    c4_c5_commit_timing,
    k1_broker_down,
    k4_rebalance,
    r1_redis_down,
    r2_redis_timeout,
    m1_parse_failure,
    m3_position_reorder,
)

SCENARIOS = {
    "c1":  c1_consumer_a_crash,
    "c2":  c2_consumer_b_crash,
    "c3":  c3_consumer_c_crash,
    "c4":  c4_c5_commit_timing,
    "k1":  k1_broker_down,
    "k4":  k4_rebalance,
    "r1":  r1_redis_down,
    "r2":  r2_redis_timeout,
    "m1":  m1_parse_failure,
    "m3":  m3_position_reorder,
}

# ANSI 색상
GREEN  = "\033[92m"
RED    = "\033[91m"
YELLOW = "\033[93m"
RESET  = "\033[0m"
BOLD   = "\033[1m"


def fmt_result(result: TestResult) -> str:
    if result.passed:
        tag = f"{GREEN}PASS{RESET}"
    elif result.expected_fail:
        tag = f"{YELLOW}FAIL (예상됨){RESET}"
    else:
        tag = f"{RED}FAIL{RESET}"
    return f"[{tag}] {result.duration_s}s\n    {result.detail}"


def run_all(keys: list[str]) -> list[TestResult]:
    runner  = ScenarioRunner()
    results = []

    print(f"\n{BOLD}{'='*60}{RESET}")
    print(f"{BOLD}  F1 파이프라인 장애 주입 테스트{RESET}")
    print(f"{BOLD}{'='*60}{RESET}\n")

    for key in keys:
        mod    = SCENARIOS[key]
        name   = mod.NAME
        exp    = mod.EXPECTED_FAIL

        label = f"[{'예상실패' if exp else '정상'}]"
        print(f"{'─'*60}")
        print(f"  {BOLD}{key.upper()}{RESET} {label}  {name}")
        print(f"{'─'*60}")

        try:
            result = mod.run(runner)
        except Exception as e:
            result = TestResult(
                name=name, passed=False,
                detail=f"테스트 실행 중 예외: {e}",
                expected_fail=exp,
            )

        results.append(result)
        print(f"  {fmt_result(result)}\n")
        time.sleep(8)  # session.timeout.ms=6s 만료 대기 후 여유

    return results


def print_summary(results: list[TestResult]) -> None:
    total         = len(results)
    passed        = sum(1 for r in results if r.passed)
    expected_fail = sum(1 for r in results if not r.passed and r.expected_fail)
    unexpected    = sum(1 for r in results if not r.passed and not r.expected_fail)

    print(f"\n{BOLD}{'='*60}{RESET}")
    print(f"{BOLD}  결과 요약{RESET}")
    print(f"{'='*60}")
    print(f"  전체:        {total}개")
    print(f"  {GREEN}PASS{RESET}:         {passed}개")
    print(f"  {YELLOW}FAIL(예상됨){RESET}: {expected_fail}개  ← Phase 2 구현 후 통과 목표")
    print(f"  {RED}FAIL(예외){RESET}:   {unexpected}개")

    for r in results:
        if not r.passed and not r.expected_fail:
            print(f"\n  {RED}예외 실패: {r.name}{RESET}")
            print(f"    → {r.detail}")

    print(f"{'='*60}\n")


def wait_kafka_ready(timeout: float = 60.0) -> bool:
    try:
        from confluent_kafka.admin import AdminClient
        admin    = AdminClient({"bootstrap.servers": "localhost:29092,localhost:29093,localhost:29094"})
        deadline = time.time() + timeout
        while time.time() < deadline:
            try:
                md = admin.list_topics(timeout=3)
                if "lap_events" in md.topics:
                    return True
            except Exception:
                pass
            time.sleep(3)
    except Exception:
        pass
    return False


def main() -> None:
    args = sys.argv[1:]

    if args:
        unknown = [a for a in args if a not in SCENARIOS]
        if unknown:
            print(f"알 수 없는 시나리오: {unknown}")
            print(f"사용 가능: {list(SCENARIOS.keys())}")
            sys.exit(1)
        keys = args
    else:
        keys = list(SCENARIOS.keys())

    print("Kafka 준비 확인 중...")
    if not wait_kafka_ready():
        print("Kafka 연결 실패 — docker compose up 후 재시도")
        sys.exit(1)
    print("Kafka 준비 완료\n")

    results = run_all(keys)
    print_summary(results)

    # 예외 실패(expected_fail=False인데 실패)가 있으면 exit code 1
    unexpected = [r for r in results if not r.passed and not r.expected_fail]
    sys.exit(1 if unexpected else 0)


if __name__ == "__main__":
    main()
