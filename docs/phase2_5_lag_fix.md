# Phase 2.5 — Consumer B/C LAG 원인 제거

> 작업일: 2026-06-04  
> 목적: Phase 3(1M EPS) 진입 전 SPEED=50x 기준 lag 병목 제거

---

## 문제 정의

Phase 2 베이스라인 측정(`docs/phase2_baseline.md`) 결과:

| Consumer | lag 현상 |
|---------|---------|
| B | 초반 764ms에서 레이스 중반 **5,000ms까지 폭증** |
| C | 전체 intervals의 **54%가 1초 이상**, 0.7%가 10초 이상 |

---

## Consumer B 원인 분석

### 원인 1: `consume(timeout=1.0)` 풀 대기

```python
msgs = consumer.consume(num_messages=500, timeout=1.0)
```

`confluent_kafka`의 `consume()`은 num_messages 채워지거나 timeout 만료 중 먼저 오는 쪽에서 리턴.  
lap_events 도착률 = 12건/s → 500건 절대 불달성 → **항상 1초 풀 대기**.

### 원인 2: 매 배치 동기 commit

```python
consumer.commit(asynchronous=False)  # 1~2건짜리 배치에도 ~8ms
```

poll 1회(1초) + 처리(<1ms) + commit(8ms) = **1.008초 cycle**  
처리량 = 12 / 1.008 = **11.9건/s** < 도착률 12건/s  
→ 초당 0.1건씩 backlog 누적 → 레이스 내내 쌓임

### 수정

```python
# timeout: 1.0 → 0.1s
msgs = consumer.consume(num_messages=BATCH_SIZE, timeout=0.1)

# commit: 매 배치 → 50건마다 (크래시 시 최대 50건 재처리, stint 체크포인트로 복구)
if processed % 50 == 0 and processed > 0:
    consumer.commit(asynchronous=False)
```

---

## Consumer C 원인 분석

### 원인: `calc_optimal_pit` O(N²)

```python
for n in range(0, remaining_laps + 1):          # 외부: 66번
    time_before = sum(... for i in range(n))     # 내부: n번
    time_after  = sum(... for i in range(...))   # 내부: (66-n)번
# 총 반복: 0+1+...+66 = 2,211번 Python 루프
```

- 456μs/call × 233 intervals/s = **106ms/s** 처리 부담
- Consumer C 전체 처리량 < 도착률 → backlog 누적

### 수정: 등차수열 합 공식 + numpy 벡터화

```
sum(a + d*i for i in range(k)) = k*a + d*k*(k-1)/2  ← 닫힌 공식
```

```python
import numpy as np

def calc_optimal_pit(my_lap, my_deg, my_base, remaining_laps, current_lap):
    n = np.arange(0, remaining_laps + 1, dtype=np.float64)
    R = remaining_laps - n
    time_before = n * my_lap + my_deg * n * (n - 1) / 2
    time_after  = R * my_base + my_deg * R * (R - 1) / 2
    total       = time_before + PIT_STOP_TIME + time_after
    return int(current_lap + np.argmin(total))
```

Python 루프 0번. numpy C 레벨 배열 연산으로 전체 시나리오 동시 계산.

---

## 결과 (SPEED=50x, 재측정)

### Consumer B

| 지표 | 수정 전 | 수정 후 |
|------|--------|--------|
| lag_avg 초반 | 764ms → 5,000ms 폭증 | **148ms → 132ms 안정** |
| lag_avg 레이스 전체 | 계속 상승 | **132ms 수렴** |
| 1s–10s 비율 | 39% | **0%** |

### Consumer C

| 지표 | 수정 전 | 수정 후 |
|------|--------|--------|
| 1s–10s 비율 | 54% | **0%** |
| 10s–30s 비율 | 0.7% | **0%** |
| calc_optimal_pit | 456μs/call | **21μs/call (22x)** |
| 25,620건 누적 절감 | — | **11초** |

---

## Phase 3 남은 병목

| 항목 | 위치 | 이슈 |
|------|------|------|
| 동기 DW flush | Consumer A | flush 중 consume 중단 → async thread 필요 |
| `dw_buffer.copy()` | Consumer A | O(N) 복사 → double buffer swap |
| Kafka 파티션 | telemetry 토픽 | 단일 파티션 → 병렬 Consumer 불가 |
| Mock 생성기 | 미구현 | 1M EPS 부하 생성기 필요 |
