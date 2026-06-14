"""
F1 파이프라인 1M EPS Mock 데이터 생성기

멀티프로세스로 telemetry를 분산 생산, 별도 프로세스로 intervals/lap_events/positions 생성.

사용법:
  python src/tests/mock_producer.py                       # 1M EPS, 120s, 4 workers
  python src/tests/mock_producer.py --eps 500000 --duration 60
  python src/tests/mock_producer.py --workers 6 --eps 1000000 --duration 180
"""

import argparse
import json
import multiprocessing as mp
import time
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent.parent))

from confluent_kafka import Producer

BOOTSTRAP = "localhost:29092,localhost:29093,localhost:29094"
DRIVERS   = ["1","2","3","4","10","11","14","16","18","20",
             "22","23","24","27","31","44","55","63","77","81"]
COMPOUNDS = ["SOFT", "MEDIUM", "HARD"]

# json.dumps 대신 문자열 포맷 — 동일 구조 메시지에서 약 2x 빠름
_TEL_TMPL = (
    '{{"driver_number":"{d}","speed":{s},"rpm":{r},'
    '"throttle":0.9,"brake":0,"gear":{g},"drs":{drs},'
    '"x":{x},"y":0.0,"distance":{dist},'
    '"lap_number":{lap},"_produced_at":{ts}}}'
)

REPORT_EVERY = 5.0  # 초


def _producer_cfg(linger_ms: int = 5) -> dict:
    return {
        "bootstrap.servers":             BOOTSTRAP,
        "linger.ms":                     linger_ms,
        "batch.size":                    131072,       # 128KB
        "compression.type":              "lz4",
        "queue.buffering.max.messages":  2_000_000,
        "queue.buffering.max.kbytes":    1_048_576,    # 1GB
        "acks":                          "1",          # leader ack만 (throughput 우선)
        "enable.idempotence":            False,
    }


# ── Worker 함수들 (최상위에 정의해야 Windows mp.spawn 호환) ──────────

def _telemetry_worker(worker_id: int, target_eps: int, duration: int,
                      result_q: mp.Queue) -> None:
    """telemetry 토픽 전용 프로세스. target_eps를 duration초 동안 유지.

    최적화:
    - 키/값 bytes 사전 인코딩 (confluent-kafka 내부 변환 제거)
    - time.time() 100건마다 1회 갱신 (hot loop에서 syscall 제거)
    - poll() 10,000건마다 1회 (callback 큐 비우기 최소화)
    """
    prod     = Producer(_producer_cfg())
    nd       = len(DRIVERS)
    drv_keys = [d.encode() for d in DRIVERS]  # bytes 키 사전 생성
    sent     = 0
    t0       = time.perf_counter()
    t_rep    = t0
    ts       = time.time()  # 100건마다 갱신

    while time.perf_counter() - t0 < duration:
        i   = sent
        di  = i % nd
        lap = (i // (nd * 50)) + 1

        if i % 100 == 0:
            ts = time.time()

        prod.produce(
            topic="telemetry",
            key=drv_keys[di],
            value=_TEL_TMPL.format(
                d=DRIVERS[di],
                s=200 + i % 80,
                r=10000 + i % 5000,
                g=(i % 7) + 1,
                drs=i % 2,
                x=float(i % 5793),
                dist=float(i % 5793),
                lap=lap,
                ts=ts,
            ).encode(),  # bytes 직접 전달
        )
        sent += 1

        # 200건마다 poll + 속도 조절 (촘촘하게 → 버스트 방지)
        if sent % 200 == 0:
            prod.poll(0)
            now = time.perf_counter()
            gap = (sent / target_eps) - (now - t0)
            if gap > 0.002:
                time.sleep(gap)
            if now - t_rep >= REPORT_EVERY:
                print(f"  [tel-{worker_id}] {sent:>10,}건 | "
                      f"{sent/(now-t0):>8,.0f} EPS", flush=True)
                t_rep = now

    prod.flush(timeout=10)
    elapsed = time.perf_counter() - t0
    result_q.put(("tel", worker_id, sent, sent / elapsed))


def _mixed_worker(int_eps: int, lap_eps: int, pos_eps: int,
                  duration: int, result_q: mp.Queue) -> None:
    """intervals / lap_events / positions 전송 프로세스."""
    prod     = Producer(_producer_cfg(linger_ms=2))
    nd       = len(DRIVERS)
    cnt      = {"intervals": 0, "lap_events": 0, "positions": 0}
    eps_map  = {"intervals": int_eps, "lap_events": lap_eps, "positions": pos_eps}
    t0       = time.perf_counter()
    t_rep    = t0

    while time.perf_counter() - t0 < duration:
        now     = time.perf_counter()
        elapsed = now - t0

        for topic, eps in eps_map.items():
            target = int(elapsed * eps)
            n = cnt[topic]
            while n < target:
                driver = DRIVERS[n % nd]
                ts     = time.time()

                if topic == "intervals":
                    val = json.dumps({
                        "driver_number":   driver,
                        "interval":        round(0.1 + (n % 100) * 0.05, 3),
                        "gap_to_leader_s": round((n % 60) * 1.2, 2),
                        "lapped":          False,
                        "_produced_at":    ts,
                    })
                elif topic == "lap_events":
                    tl = (n // nd) + 1
                    val = json.dumps({
                        "driver_number": driver,
                        "lap_number":    tl,
                        "lap_time_s":    round(88.0 + (n % 20) * 0.1, 3),
                        "tyre_life":     tl,
                        "compound":      COMPOUNDS[n % 3],
                        "is_accurate":   True,
                        "pit_in":        False,
                        "pit_out":       False,
                        "fresh_tyre":    1 if tl == 1 else 0,
                        "_produced_at":  ts,
                    })
                else:  # positions
                    val = json.dumps({
                        "driver_number": driver,
                        "position":      (n % nd) + 1,
                        "_produced_at":  ts,
                    })

                prod.produce(topic=topic, key=driver, value=val)
                n += 1

            cnt[topic] = n

        prod.poll(0)

        if now - t_rep >= REPORT_EVERY:
            total = sum(cnt.values())
            print(
                f"  [mixed] total={total:>8,} | "
                f"int={cnt['intervals']:,} "
                f"lap={cnt['lap_events']:,} "
                f"pos={cnt['positions']:,}",
                flush=True,
            )
            t_rep = now

    prod.flush(timeout=10)
    total   = sum(cnt.values())
    elapsed = time.perf_counter() - t0
    result_q.put(("mixed", 0, total, total / max(elapsed, 0.001)))


# ── 메인 ──────────────────────────────────────────────────────

def main() -> None:
    ap = argparse.ArgumentParser(description="F1 1M EPS Mock 생성기")
    ap.add_argument("--eps",      type=int, default=1_000_000,
                    help="목표 telemetry EPS (기본: 1,000,000)")
    ap.add_argument("--duration", type=int, default=120,
                    help="실행 시간 초 (기본: 120)")
    ap.add_argument("--workers",  type=int, default=4,
                    help="telemetry worker 프로세스 수 (기본: 4)")
    ap.add_argument("--int-eps",  type=int, default=10_000,
                    help="intervals EPS (기본: 10,000)")
    ap.add_argument("--lap-eps",  type=int, default=200,
                    help="lap_events EPS (기본: 200)")
    ap.add_argument("--pos-eps",  type=int, default=200,
                    help="positions EPS (기본: 200)")
    args = ap.parse_args()

    per_worker = args.eps // args.workers

    print(f"\n{'='*60}")
    print(f"  F1 Mock 생성기")
    print(f"  telemetry : {args.eps:,} EPS × {args.duration}s")
    print(f"              {args.workers} workers × {per_worker:,} EPS each")
    print(f"  intervals : {args.int_eps:,} EPS")
    print(f"  lap_events: {args.lap_eps:,} EPS")
    print(f"  positions : {args.pos_eps:,} EPS")
    print(f"  총 목표   : {args.eps + args.int_eps + args.lap_eps + args.pos_eps:,} EPS")
    print(f"{'='*60}\n")

    result_q = mp.Queue()
    procs    = []

    for i in range(args.workers):
        p = mp.Process(
            target=_telemetry_worker,
            args=(i, per_worker, args.duration, result_q),
            daemon=True,
        )
        p.start()
        procs.append(p)

    if args.int_eps > 0 or args.lap_eps > 0 or args.pos_eps > 0:
        pm = mp.Process(
            target=_mixed_worker,
            args=(args.int_eps, args.lap_eps, args.pos_eps, args.duration, result_q),
            daemon=True,
        )
        pm.start()
        procs.append(pm)

    for p in procs:
        p.join()

    results = []
    while not result_q.empty():
        results.append(result_q.get_nowait())

    tel_sent = sum(r[2] for r in results if r[0] == "tel")
    tel_eps  = sum(r[3] for r in results if r[0] == "tel")

    print(f"\n{'='*60}")
    print(f"  완료 요약")
    for r in sorted(results, key=lambda x: (x[0], x[1])):
        print(f"    {r[0]}-{r[1]}: {r[2]:>12,}건 | {r[3]:>10,.0f} EPS")
    print(f"  telemetry 합계: {tel_sent:>12,}건 | {tel_eps:>10,.0f} EPS")
    print(f"{'='*60}\n")


if __name__ == "__main__":
    mp.freeze_support()  # Windows spawn 방식 필수
    main()
