"""
Consumer A 수평 확장 테스트

1개 인스턴스로는 감당 못하는 EPS를 N개 인스턴스로 해결하는 것을 실증.

실행:
  python src/tests/run_scale_test.py                       # 기본값
  python src/tests/run_scale_test.py --eps 60000 --mock-workers 4

사전 조건:
  - Docker 실행 중 (Kafka 3개 + Redis)
  - 토픽 생성 완료 (telemetry 20 파티션)
"""

import argparse
import os
import re
import subprocess
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent.parent))

from confluent_kafka import Consumer as KConsumer, TopicPartition

PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent
PYTHON       = str(PROJECT_ROOT / "venv" / "Scripts" / "python.exe")
LOG_A        = PROJECT_ROOT / "logs" / "consumer_a.log"
DW_DIR       = PROJECT_ROOT / "dw" / "live"
BOOTSTRAP    = "localhost:29092,localhost:29093,localhost:29094"
TOPIC        = "telemetry"
N_PARTITIONS = 20

GREEN  = "\033[92m"
RED    = "\033[91m"
YELLOW = "\033[93m"
BOLD   = "\033[1m"
RESET  = "\033[0m"


# ── Kafka offset 측정 ────────────────────────────────────────

def get_hwm() -> dict:
    """현재 각 파티션의 high watermark 반환 (시나리오 기준점용)."""
    c = KConsumer({
        "bootstrap.servers":  BOOTSTRAP,
        "group.id":           "__hwm-probe__",
        "enable.auto.commit": False,
    })
    try:
        return {
            p: c.get_watermark_offsets(TopicPartition(TOPIC, p), timeout=5)[1]
            for p in range(N_PARTITIONS)
        }
    finally:
        c.close()


def kafka_lag(group_id: str, start_hwm: dict) -> int:
    """이 시나리오에서 생산된 메시지 중 아직 소비 안 된 수.

    start_hwm: 시나리오 시작 직전 high watermark (이전 테스트 메시지 제외 기준점)
    커밋 기록 없으면 start_hwm을 committed로 간주 — AUTO_OFFSET_RESET=latest와 동일 의미.
    """
    c = KConsumer({
        "bootstrap.servers":  BOOTSTRAP,
        "group.id":           group_id,
        "enable.auto.commit": False,
    })
    try:
        tps       = [TopicPartition(TOPIC, p) for p in range(N_PARTITIONS)]
        committed = c.committed(tps, timeout=10)
        total_lag = 0
        for tp in committed:
            _, hi = c.get_watermark_offsets(tp, timeout=5)
            start = start_hwm[tp.partition]
            # 커밋 없거나 start_hwm 이전이면 start_hwm 사용
            off = tp.offset if (tp.offset is not None and tp.offset >= start) else start
            total_lag += max(0, hi - off)
        return total_lag
    finally:
        c.close()


def produced_count(group_id: str) -> int:
    """telemetry 토픽에 쌓인 최신 offset 합계."""
    c = KConsumer({
        "bootstrap.servers":  BOOTSTRAP,
        "group.id":           "__scale-test-probe__",
        "enable.auto.commit": False,
    })
    try:
        total = 0
        for p in range(N_PARTITIONS):
            lo, hi = c.get_watermark_offsets(TopicPartition(TOPIC, p), timeout=5)
            total += hi
        return total
    finally:
        c.close()


# ── 유틸 ──────────────────────────────────────────────────────

def clear_log():
    LOG_A.parent.mkdir(exist_ok=True)
    LOG_A.write_text("", encoding="utf-8")


def wait_log(pattern: str, timeout: float = 30.0) -> bool:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            if re.search(pattern, LOG_A.read_text(encoding="utf-8", errors="ignore")):
                return True
        except FileNotFoundError:
            pass
        time.sleep(0.3)
    return False


def kill_all(procs: list) -> None:
    for p in procs:
        try:
            p.kill()
            p.wait(timeout=5)
        except Exception:
            pass


def lag_summary(lag_dict: dict | None) -> str:
    if not lag_dict:
        return "측정 불가"
    total = sum(lag_dict.values()) or 1
    parts = []
    for k, v in lag_dict.items():
        pct = v / total * 100
        if pct > 0.5:
            color = GREEN if "0-100ms" in k else (YELLOW if "100ms-1s" in k else RED)
            parts.append(f"{color}{k}:{pct:.0f}%{RESET}")
    return "  ".join(parts) if parts else "모두 0"


def parse_last_lag(log_text: str) -> dict | None:
    matches = re.findall(r"Lag 분포.*?(\{[^}]+\})", log_text, re.DOTALL)
    if not matches:
        return None
    try:
        import json
        return json.loads(matches[-1].replace("'", '"'))
    except Exception:
        return None


def parse_tail_lag_window(log_text: str) -> dict | None:
    """누적 [Lag 분포] 중 마지막 두 스냅샷의 차이.

    lag_buckets는 컨슈머 시작 이후 누적값이라 초반 백로그가 끝까지
    비율에 섞인다. 마지막 ~1000건(직전 스냅샷과의 차이)만 보면
    drain 끝 시점의 "지금 들어오는 메시지"의 실제 lag을 알 수 있다.
    """
    matches = re.findall(r"Lag 분포.*?(\{[^}]+\})", log_text, re.DOTALL)
    if len(matches) < 2:
        return None
    try:
        import json
        prev = json.loads(matches[-2].replace("'", '"'))
        last = json.loads(matches[-1].replace("'", '"'))
        diff = {k: max(0, last.get(k, 0) - prev.get(k, 0)) for k in last}
        if sum(diff.values()) == 0:
            return None
        return diff
    except Exception:
        return None


# ── 시나리오 실행 ──────────────────────────────────────────────

def run_scenario(
    n_consumers: int,
    mock_workers: int,
    target_eps: int,
    duration: int,
    drain_s: int,
) -> dict:
    clear_log()
    # 타임스탬프 포함 → 이전 테스트 committed offset 재사용 방지
    group_id  = f"scale-{n_consumers}-{int(time.time())}"
    start_hwm = get_hwm()   # 시나리오 시작 전 기준점
    procs = []

    # 인스턴스를 1초 간격으로 순차 기동 (cascading rebalance 방지)
    for i in range(n_consumers):
        p = subprocess.Popen(
            [PYTHON, str(PROJECT_ROOT / "src" / "consumers" / "telemetry.py")],
            cwd=str(PROJECT_ROOT),
            env={
                **os.environ,
                "PYTHONUTF8":        "1",
                "KAFKA_GROUP_ID":    group_id,
                "AUTO_OFFSET_RESET": "latest",
            },
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        procs.append(p)
        if i < n_consumers - 1:
            time.sleep(1.5)  # 리밸런싱 안정화 후 다음 인스턴스 투입

    # 마지막 인스턴스까지 파티션 할당 완료 대기
    if not wait_log("텔레메트리 구독 시작", timeout=30):
        kill_all(procs)
        return {"error": "Consumer A 시작 타임아웃"}
    time.sleep(3)  # 최종 리밸런싱 안정화

    # Mock 생성기 실행
    mock = subprocess.run(
        [
            PYTHON, str(PROJECT_ROOT / "src" / "tests" / "mock_producer.py"),
            "--eps",      str(target_eps),
            "--duration", str(duration),
            "--workers",  str(mock_workers),
            "--int-eps",  "0",
            "--lap-eps",  "0",
            "--pos-eps",  "0",
        ],
        cwd=str(PROJECT_ROOT),
        capture_output=True, text=True,
        timeout=duration + 30,
    )

    # 백로그 소화 대기
    time.sleep(drain_s)

    # Kafka consumer group lag 측정 (이 시나리오 생산분만)
    remaining = kafka_lag(group_id, start_hwm)

    kill_all(procs)

    # 생산 건수 (mock output에서)
    produced = 0
    m = re.search(r"telemetry 합계:\s*([\d,]+)건", mock.stdout or "")
    if m:
        produced = int(m.group(1).replace(",", ""))

    # 처리 건수 = 생산 - 남은 것
    processed = max(0, produced - remaining)
    coverage  = round(processed / produced * 100, 1) if produced else 0

    log_text = LOG_A.read_text(encoding="utf-8", errors="ignore")
    lag_dict      = parse_last_lag(log_text)
    tail_lag_dict = parse_tail_lag_window(log_text)

    return {
        "n_consumers": n_consumers,
        "target_eps":  target_eps,
        "produced":    produced,
        "remaining":   remaining,
        "processed":   processed,
        "coverage_pct": coverage,
        "lag_dict":      lag_dict,
        "tail_lag_dict": tail_lag_dict,
        # PASS = 잔여 < 2초치 메시지
        "pass":        remaining < target_eps * 2,
    }


# ── 메인 ──────────────────────────────────────────────────────

def main():
    ap = argparse.ArgumentParser(description="Consumer A 수평 확장 테스트")
    ap.add_argument("--eps",           type=int, default=60_000)
    ap.add_argument("--duration",      type=int, default=30)
    ap.add_argument("--drain",         type=int, default=30,
                    help="생산 종료 후 소화 대기 시간 초 (기본: 30)")
    ap.add_argument("--mock-workers",  type=int, default=4)
    ap.add_argument("--max-consumers", type=int, default=4)
    args = ap.parse_args()

    print(f"\n{BOLD}{'='*62}{RESET}")
    print(f"{BOLD}  Consumer A 수평 확장 테스트{RESET}")
    print(f"  목표 EPS  : {args.eps:,}")
    print(f"  실행 시간 : {args.duration}s + drain {args.drain}s")
    print(f"  PASS 기준 : 잔여 메시지 < {args.eps*2:,}건 (2초치)")
    print(f"{BOLD}{'='*62}{RESET}\n")

    results = []
    for n in range(1, args.max_consumers + 1):
        print(f"{'─'*62}")
        print(f"  {BOLD}Scenario {n}{RESET}: Consumer A × {n}개  "
              f"(기동 간격 1.5s, 인스턴스당 ~{args.eps//n:,} EPS)")
        print(f"{'─'*62}")

        r = run_scenario(
            n_consumers=n,
            mock_workers=args.mock_workers,
            target_eps=args.eps,
            duration=args.duration,
            drain_s=args.drain,
        )
        results.append(r)

        if "error" in r:
            print(f"  {RED}ERROR: {r['error']}{RESET}\n")
            continue

        verdict = f"{GREEN}PASS{RESET}" if r["pass"] else f"{RED}FAIL{RESET}"
        remain_color = GREEN if r["remaining"] < args.eps * 2 else RED
        print(f"  생산: {r['produced']:>10,}건  "
              f"잔여(Kafka lag): {remain_color}{r['remaining']:>10,}건{RESET}  "
              f"처리: {r['processed']:>10,}건")
        print(f"  In-process Lag (누적)    : {lag_summary(r['lag_dict'])}")
        print(f"  In-process Lag (최근 구간): {lag_summary(r['tail_lag_dict'])}")
        print(f"  판정: {verdict}")
        print()

        time.sleep(8)

    print(f"\n{BOLD}{'='*62}{RESET}")
    print(f"{BOLD}  결과 요약  (목표: {args.eps:,} EPS){RESET}")
    print(f"{'='*62}")
    print(f"  {'인스턴스':>8}  {'잔여(lag)':>12}  {'커버리지':>8}  {'판정':>6}")
    print(f"  {'─'*8}  {'─'*12}  {'─'*8}  {'─'*6}")

    for r in results:
        if "error" in r:
            print(f"  {'?':>8}개  {'ERROR':>12}  {'─':>8}  {RED}FAIL{RESET}")
            continue
        verdict = f"{GREEN}PASS{RESET}" if r["pass"] else f"{RED}FAIL{RESET}"
        print(f"  {r['n_consumers']:>8}개  "
              f"{r['remaining']:>12,}건  "
              f"{r['coverage_pct']:>7}%  "
              f"{verdict}")

    print(f"{'='*62}\n")

    pass_at = next((r["n_consumers"] for r in results
                    if not r.get("error") and r["pass"]), None)
    if pass_at:
        print(f"  → {args.eps:,} EPS 처리에 Consumer A {BOLD}{pass_at}개{RESET} 필요")
    else:
        print(f"  → {args.max_consumers}개로도 부족. --drain 늘리거나 --max-consumers 증가 필요")


if __name__ == "__main__":
    main()
