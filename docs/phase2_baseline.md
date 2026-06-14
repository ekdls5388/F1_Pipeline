# F1 파이프라인 Phase 2 베이스라인

> 측정일: 2026-06-04  
> 조건: SPEED=50x, 총 767,632 이벤트, 소요 ~110s  
> 목적: Phase 3 (1M EPS) 전 현재 구조와 성능 기록

---

## 1. 전체 아키텍처

```
[실제 F1 데이터 / Mock 생성기]
        ↓ produce (lz4 압축, linger.ms=50)
[Kafka 3-broker cluster]
   ├── telemetry      (739,956건/레이스)
   ├── lap_events     (1,310건/레이스)
   ├── intervals      (25,620건/레이스)
   ├── positions      (744건/레이스)
   └── strategy_updates  (Consumer B가 생산)

[Consumer A] telemetry → DW CSV + Redis (Grafana)
[Consumer B] lap_events → 열화율 계산 → strategy_updates + Redis
[Consumer C] intervals + positions + strategy_updates → 갭/피트 분석 → Redis
```

---

## 2. Consumer A — 텔레메트리 수집기

**역할**: 원시 텔레메트리를 전량 DW(CSV)에 보존 + Grafana용 다운샘플 Redis 쓰기

**처리 흐름**:
1. `telemetry` 토픽 consume (배치 500건)
2. 모든 메시지를 `dw_buffer[]` 에 적재
3. 버퍼 ≥ 2,000건 **또는** 10초 경과 → `flush_dw()` → CSV append
4. flush 완료 후 `consumer.commit(asynchronous=False)` → offset 저장
5. 드라이버당 N건(=5)마다 Redis pipeline HSET (다운샘플)

**장애 대응 (Phase 2)**:
- `enable.auto.commit=False` — flush 전 커밋 없음
- SIGKILL → 재시작 시 미커밋 메시지 재수신 → CSV 복구
- Redis 타임아웃/연결오류 → skip & 재연결 (DW 저장은 영향 없음)

**핵심 설계 결정**:
- flush → commit 순서 엄수: commit 먼저 하면 flush 실패 시 데이터 유실
- `dw_buffer.copy()` 후 flush: flush 도중 새 메시지가 버퍼를 오염시키지 않도록

---

## 3. Consumer B — 전략 분석기

**역할**: 랩 이벤트에서 타이어 열화율 계산 → 피트 윈도우 추정 → 하위 Consumer에 전달

**처리 흐름**:
1. `lap_events` 토픽 consume (배치 500건)
2. 드라이버별 `stint_state` 관리 (랩타임 누적)
3. 랩 2개 이상 쌓이면 `model.predict(lap_times, compound, tyre_life)` 호출
4. `deg_rate > 0.3` 이면 PIT ALERT 발생
5. `strategy:{driver}` Redis HSET + `strategy_updates` 토픽 produce
6. 배치 완료 후 manual commit

**모델 레이어**:
- `MODEL=hybrid` (기본): compound별 alpha 블렌딩(v2) + v2 실패 시 v1 fallback
- `USE_MODEL_SERVER=true` 시 FastAPI HTTP 호출 (in-process 대비 +7.5ms 오버헤드 허용)

**장애 대응 (Phase 2)**:
- `enable.auto.commit=False` + manual commit (at-least-once)
- 스틴트 시작 offset → `checkpoints/stint_offsets.json` atomic write
- `on_assign`: 재시작/리밸런싱 시 Kafka replay로 `stint_state` 재구축
- `on_revoke`: 파티션 반환 전 commit (체크포인트-offset 정합성 보장)
- 동적 lap timeout: `lap_time × 20% / SPEED` 초 미수신 시 결측치 처리

---

## 4. Consumer C — 갭 모니터 / 피트 의사결정

**역할**: 드라이버 간 간격 + 전략 데이터로 언더컷 가능성 / 최적 피트 랩 계산

**처리 흐름**:
1. `intervals`, `positions`, `strategy_updates` 3개 토픽 동시 구독
2. 배치 내 `strategy_updates` 먼저 처리 → 같은 배치의 intervals가 최신 전략 참조
3. `positions` → `positions_state[driver]` 갱신 (인메모리 + Redis)
4. `strategy_updates` → `strategy_cache[driver]` 갱신 (인메모리)
5. `intervals` 처리:
   - 전략 미확보(`my_base==0`) → gap만 Redis 저장
   - 전략 확보 → `calc_optimal_pit()` + `calc_undercut()` → `gap:{driver}` Redis HSET
6. 배치 완료 후 manual commit

**핵심 계산**:
- `calc_optimal_pit(my_lap, my_deg, my_base, remaining_laps)`: 0~N랩 각 피트인 시나리오 총 완주시간 비교 → O(N²) 시간복잡도
- `calc_undercut(interval, ...)`: 피트인 후 랩마다 갭 감소 시뮬레이션

**장애 대응 (Phase 2)**:
- `enable.auto.commit=False` + manual commit
- 재시작 시 `_restore_from_redis()`: `position:*` Redis scan → `positions_state` 복구
- 재시작 시 `_restore_strategy_cache()`: `strategy_updates` 토픽 **assign()** 직접 재생 → `strategy_cache` 복구
  - ⚠️ subscribe() 사용 시 rebalance 지연으로 empty poll 소진 → 0건 복구 버그 수정됨
- M3: `positions` 메시지 `_produced_at` 비교 → 순서 역전 무시

---

## 5. Phase 2 베이스라인 LAG 측정

> SPEED=50x 기준 (wall-clock EPS ≈ 7,000/s)  
> 실제 레이스 SPEED=1 기준이면 lag는 대폭 감소하나, Phase 3 목표(1M EPS)와 비교 시 이 수치가 의미있음

### Consumer A (Telemetry) — 739,956건

| Lag 구간 | 건수 | 비율 |
|---------|------|------|
| 0–100ms | 185,317 | 25% |
| 100ms–1s | 286,767 | 39% |
| 1s–10s | 266,651 | 36% |
| 10s–30s | 0 | 0% |

- **avg latency**: 90–136ms (레이스 진행에 따라 상승)
- **p99 latency**: ~200ms
- 처리 속도: 배치당 500건 처리, DW flush 10s/2000건 주기

### Consumer B (Strategy) — 1,310건 (lap_events만 처리)

| Lag 구간 | 건수 | 비율 |
|---------|------|------|
| 0–100ms | 69 | 5% |
| 100ms–1s | 729 | 56% |
| 1s–10s | 512 | 39% |
| 10s–30s | 0 | 0% |

- **lag_avg**: ~2,000ms (레이스 중반)
- **Model latency** (in-process hybrid): avg=**0.87ms**, p99=**2.79ms**
- Consumer B는 랩 이벤트만 처리 (전체 이벤트의 0.17%) → 절대 건수 적음

### Consumer C (Gap Monitor) — ~26,000건 (intervals 기준)

| Lag 구간 | 건수 | 비율 |
|---------|------|------|
| 0–100ms | 70 | 0.3% |
| 100ms–1s | 11,714 | 44% |
| 1s–10s | 14,398 | 54% |
| 10s–30s | 182 | 0.7% |

- 10s 이상 Lag 182건 존재 (전략 미확보 초기 구간으로 추정)

---

## 6. Phase 3 진입 전 병목 분석

| 항목 | 현재 | 문제점 | Phase 3 해결책 |
|------|------|--------|--------------|
| Consumer A DW flush | 동기, 2000건마다 | flush 중 consume 중단 | async flush thread |
| Consumer A 버퍼 복사 | `dw_buffer.copy()` | O(N) 복사 비용 | buffer swap (double buffer) |
| Consumer C `calc_optimal_pit` | O(N²) nested loop | remaining_laps=66 → 66² = 4,356 연산/건 | numpy 벡터화 |
| Producer throughput | ~7,000 EPS (SPEED=50) | 1M EPS 목표 대비 143배 부족 | Mock 생성기 + 파티션 튜닝 |
| Kafka 파티션 | 각 토픽 기본값 | 병렬 처리 제한 | telemetry 토픽 파티션 수 증가 |

---

## 7. 장애 시나리오 검증 결과 (Phase 2 완료)

| 시나리오 | 결과 | 비고 |
|---------|------|------|
| C1: Consumer A SIGKILL (dw_buffer 유실) | **PASS** | manual commit → 재시작 시 CSV 복구 |
| C2: Consumer B SIGKILL (stint_state 손실) | PASS | Kafka replay 복구 |
| C3: Consumer C SIGKILL (positions/strategy 손실) | **PASS** | Redis + assign() replay 복구 |
| C4/C5: auto.commit 타이밍 | PASS | manual commit 전환 완료 |
| K1: 브로커 1개 다운 | PASS | MIN_INSYNC_REPLICAS=2 |
| K4: 리밸런싱 정합성 | PASS | on_revoke commit + on_assign replay |
| R1: Redis 완전 다운 | PASS | skip & log, 파이프라인 유지 |
| R2: Redis 과부하 | PASS | socket_timeout=0.1s skip |
| M1: JSON 파싱 실패 | PASS | skip & log |
| M3: positions 순서 역전 | PASS | _produced_at 타임스탬프 비교 |
