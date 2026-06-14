프로젝트 - F1 실시간 텔레메트리 기반 피트 전략 자동화 파이프라인
김다인
대규모 텔레메트리 스트림 환경에서 피트 윈도우 전략을 자동 계산하고, 장애 상황에서도 살아남는 실시간 데이터 파이프라인 구현

| 항목 | 내용 |
|---|---|
| 프로젝트 유형 | 개인 사이드 프로젝트 (실시간 데이터 파이프라인 / 시스템 엔지니어링) |
| 핵심 성과 | 10배속(1,500 EPS) 환경 E2E latency 100ms 이하 달성 · 장애 시나리오 10종 PASS · Consumer 처리량 6.7배(114→770 msg/s) 개선 |
| 주요 기술 | Python, Apache Kafka(KRaft, 3-broker 클러스터), Redis, Grafana, FastAPI, confluent-kafka, numpy |
| GitHub | (저장소 링크 추가 필요) |

※ 보다 자세한 내용은 `docs/`, `pivots/` 디렉터리의 분석 문서를 참조.

---

## 1. 프로젝트 개요

### 배경 및 문제 정의
F1 레이스 중계 데이터(텔레메트리, 구간 인터벌)를 실시간 스트림으로 가정하고, 다음 3가지 목표를 갖는 파이프라인을 직접 구축하는 프로젝트이다.

1. **피트 윈도우 전략 계산 자동화** — 타이어 열화율 기반으로 최적 피트인 랩을 실시간 계산
2. **장애 대응 능력** — Consumer 크래시, 브로커 다운, Redis 장애 등에서도 파이프라인이 살아남도록 설계
3. **고빈도 데이터 환경에서 버티는 능력** — 배속을 높여 EPS(초당 이벤트)를 늘려도 LAG 없이 처리

### 전체 아키텍처
```
[Producer: CSV 레이스 데이터 재생(SPEED배속)]
        │
        ▼
[Kafka 3-broker 클러스터 (KRaft, topic당 20파티션, RF=3, min.insync.replicas=2)]
        │
   ┌────┼────────────────┐
   ▼    ▼                 ▼
Consumer A          Consumer B            Consumer C
(telemetry 적재     (lap_events →         (intervals →
 + DW CSV flush)     열화율/전략 계산)      갭/언더컷 모니터)
   │                    │  │                   ▲
   ▼                    │  └─ strategy_updates(Kafka, compacted) ──┘ (in-memory cache)
  Redis ◄────────────────┘
   │
   ▼
Grafana 대시보드
```

---

## 2. 기술 스택 & 핵심 설계 결정

| 영역 | 사용 기술 | 선택 근거 |
|---|---|---|
| 메시징 | Kafka 3-broker (KRaft 모드) | 브로커 장애 시에도 쓰기/읽기 유지 검증 (RF=3, min.insync.replicas=2) |
| 모델 서빙 | Protocol 기반 `DegradationModel` 인터페이스 + FastAPI `/predict` | 모델 교체(v1→v2→hybrid→외부 AI/RL) 시 Consumer 코드 무변경 |
| Consumer 간 통신 | Redis hgetall → Kafka topic(log compaction) + in-memory cache | TCP 왕복 제거로 처리량 6.7배 향상 |
| 상태 복구 | manual commit + Redis 기반 상태 스냅샷 복구 | Consumer 크래시 시 `stint_state`/`positions_state`/`strategy_cache` 재구성 |
| 시각화 | Grafana + Redis datasource | 실시간 전략/갭 대시보드 |

### 핵심 설계 결정 3가지

**① Consumer B→C 통신: Redis 동기 호출 → Kafka topic + 인메모리 캐시**
Consumer C는 `intervals` 메시지마다 Redis `hgetall`을 2회 호출했는데, loopback이라도 TCP 왕복이 메시지당 3회 발생해 처리 시간의 91.5%를 차지했다. 이를 `strategy_updates`(log-compacted) 토픽 구독 + `strategy_cache` dict로 교체해 읽기 시간을 5.16ms → 0.00ms로 줄였고, 메시지당 처리 시간이 8.71ms → 1.15~1.54ms(6.7배)로 개선되었다. Cold start(캐시 미워밍) 구간은 graceful degradation으로 gap만 저장하고 undercut 계산을 skip하도록 처리했다.

**② 멀티 Consumer + Double buffer 기반 백프레셔 설계**
Consumer A는 텔레메트리를 전량 DW(CSV)에 저장하면서 동시에 Grafana용 다운샘플링(드라이버당 5건 중 1건) Redis 기록을 수행한다. 동기 flush로 인한 블로킹을 막기 위해 double buffer + 별도 flush 스레드를 두어, "이전 flush가 끝나야 다음 버퍼 교체"라는 백프레셔 구조로 인스턴스당 EPS 한계를 자연스럽게 제어했다.

**③ at-least-once + 체크포인트 기반 장애 복구**
`enable.auto.commit: False`로 전환하고 배치 처리 후 manual commit, Consumer B/C는 Redis 체크포인트(`stint_offset`, `positions_state`, `strategy_cache`)를 기반으로 재시작 시 상태를 복구한다. 브로커 리밸런싱 시에는 `on_assign`/`on_revoke` 콜백으로 체크포인트 정합성을 맞췄다.

---

## 3. 트러블슈팅 & 결과

### [1] Cold start 문제
파이프라인 기동 직후에는 `strategy_updates` 캐시가 비어 있어 Consumer C의 undercut 계산이 불가능하다. 이를 에러로 처리하지 않고 "gap만 저장 + undercut 계산 skip"으로 graceful degradation 처리해, Consumer B가 충분히 데이터를 쌓을 때까지 파이프라인이 정상 종료되지 않도록 했다.

### [2] 50배속(약 7,500 EPS) 환경에서의 Redis 쓰기 경합 → Backpressure
배속을 올리자 Consumer A/B/C의 Kafka lag이 단조 증가했다. 원인은 메시지당 Redis 왕복(읽기+쓰기)이 누적되어 처리량이 도착률을 따라가지 못한 것이었다. 다음 3가지로 해결했다.
- **Redis Pipeline 전환**: 배치 내 여러 메시지의 Redis 쓰기를 `pipeline()`으로 묶어 왕복 횟수를 줄임
- **배치 수신**: `consumer.consume(num_messages=500, timeout=...)`로 메시지를 배치 단위로 처리
- **도메인 로직 개선**: Consumer A는 드라이버당 5건마다 1건만 Redis에 기록(다운샘플링, Redis 쓰기 ~95% 감소), Consumer C는 `calc_optimal_pit`을 O(N²) 루프에서 numpy 벡터화로 교체(22배 속도 향상)

### [3] Consumer B/C LAG 폭증 원인 제거
- Consumer B: `consume(timeout=1.0)` → `0.1`, 매 배치 commit → 50건마다 commit으로 변경. lag_avg **5,000ms → 132ms**, 1초 이상 지연 비율 **39% → 0%**
- Consumer C: `calc_optimal_pit` numpy 벡터화로 1초 이상 지연 비율 **54% → 0%**

### 장애 대응 검증 (10종 시나리오 PASS)
Consumer 크래시(C1~C5), 브로커 장애(K1~K4), Redis 장애(R1~R2), 메시지 이상(M1~M4) 시나리오를 직접 작성한 fault-injection 러너(`src/tests/fault_injection`)로 검증했다. 검증 과정에서 Consumer C 재시작 시 `strategy_cache` 복구가 0건으로 실패하는 버그를 발견 — `subscribe()` 시 리밸런싱 지연으로 empty poll이 먼저 소진되는 문제였고, `assign()`으로 변경해 해결했다.

---

## 4. 최종 결과

- **10배속(1,500 EPS) 환경에서 E2E latency 100ms 이하 달성**
- Consumer C 처리 한계 114 msg/s → 770 msg/s (6.7배)
- 장애 시나리오 10종(C1~C5, K1~K4 중 K2 제외, R1~R2, M1/M3) PASS
- 모델 서빙 구조: in-process 0.2ms vs HTTP 7.7ms (오버헤드 +7.5ms는 랩 단위 의사결정에서 무시 가능 수준으로 판단)

---

## 5. 진행 중 / 향후 계획 (현재 미완료 항목)

- **실시간 네트워크 환경 성능 검증**: 현재 Producer는 CSV 레이스 데이터를 SPEED 배속으로 재생하는 방식으로, 실제 외부 API(OpenF1 등) 연동 기반의 네트워크 환경 검증은 아직 진행 전이다.
- **DW 기반 전략 모델 고도화(비선형 타이어 열화 모델)**: Consumer A가 `dw/live/`에 텔레메트리 전량을 CSV로 적재하고 있으나, 이를 활용한 비선형 열화 공식(`wear^1.8 × 8` 등) 도입이나 모델 재학습은 아직 착수하지 않았다. 현재 v1/v2/hybrid 모델은 모두 선형회귀 기반이다.
- **1M EPS 검증(Phase 3)**: Mock 데이터 생성기 구축은 진행 중이며, 2분간 LAG-free를 유지하는 최종 검증은 아직 완료되지 않았다.
