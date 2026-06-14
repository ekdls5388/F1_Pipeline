"""
입력 : data/raw/*.csv
출력 : data/staged/*.csv

처리 내용:
1. intervals - gap_to_leader float 변환, lapped 플래그
2. race_control - SESSION STARTED 이후 데이터만 유지
3. laps, telemetry, weather - 그대로 복사 (처리 불필요)
 
[Engineering Note]
intervals interval 컬럼 보간 미시도 이유:
- 타임스탬프 순서 != 레이스 순위
- gap_to_leader와 interval은 독립적인 값 (피트스탑/추월 시 관계 깨짐)
- 3가지 보간 방법 시도 후 모두 기각 (intervals_analysis.md 참고)
- Consumer C에서 gap_to_leader로 대체 사용
 
intervals 첫 번째 행(그리드 출발 순서) 유지:
- race_start 이전 데이터 포함해서 전송
- Producer에서 토픽별 분기 처리
"""

import pandas as pd
import shutil
import os

RAW_DIR = "./data/raw"
STAGED_DIR = "./data/staged"



os.makedirs(STAGED_DIR, exist_ok=True)


print("레이스 시작 시각 추출 중...")
df_rc = pd.read_csv(f"{RAW_DIR}/race_control.csv")
df_rc["date"] = pd.to_datetime(df_rc["date"], format="ISO8601", errors="coerce", utc=True)
 
race_start = df_rc[df_rc["message"] == "SESSION STARTED"]["date"].iloc[0]
print(f"  race_start: {race_start}")

# ── 1. intervals ──────────────────────────────────────────────
print("\n[1/5] intervals 처리")
df_int = pd.read_csv(f"{RAW_DIR}/intervals.csv")
before = len(df_int)
 
# gap_to_leader float 변환 + lapped 플래그
df_int["lapped"] = df_int["gap_to_leader"].astype(str).str.contains("LAP", na=False)
df_int["gap_to_leader_s"] = pd.to_numeric(df_int["gap_to_leader"], errors="coerce")


# 타임스탬프 파싱 (race_start 이전 포함 전체 유지 → Producer에서 처리)
df_int["date"] = pd.to_datetime(df_int["date"], format="ISO8601", errors="coerce", utc=True)
df_int_init = df_int[df_int["date"] < race_start]
df_int = df_int[df_int["date"] >= race_start]
df_int_init.to_csv(f"{STAGED_DIR}/intervals_init.csv", index=False)
df_int.to_csv(f"{STAGED_DIR}/intervals.csv", index=False)
print(f"  {before:,}행 → {len(df_int):,}행")
print(f"  lapped=True: {df_int['lapped'].sum()}건")
print(f"  gap_to_leader_s NaN: {df_int['gap_to_leader_s'].isna().sum()}건")
 
# ── 2. race_control ───────────────────────────────────────────
print("\n[2/5] race_control 처리")
before = len(df_rc)
df_rc = df_rc[df_rc["date"] >= race_start]
df_rc.to_csv(f"{STAGED_DIR}/race_control.csv", index=False)
print(f"  {before}행 → {len(df_rc)}행 (race_start 이전 {before - len(df_rc)}건 제거)")
 
# ── 3. laps ───────────────────────────────────────────────────
print("\n[3/5] laps, telemetry, weather (처리 불필요)")
shutil.copy(f"{RAW_DIR}/laps.csv",         f"{STAGED_DIR}/laps.csv")
shutil.copy(f"{RAW_DIR}/weather.csv",       f"{STAGED_DIR}/weather.csv")

tel_file = "telemetry_all.csv" if os.path.exists(f"{RAW_DIR}/telemetry_all.csv") else "telemetry_top3.csv"
shutil.copy(f"{RAW_DIR}/{tel_file}", f"{STAGED_DIR}/telemetry.csv")


# 4. positions 초기값
df_pos = pd.read_csv(f"{RAW_DIR}/positions.csv")
df_pos["date"] = pd.to_datetime(df_pos["date"], format="ISO8601", utc=True, errors="coerce")

df_pos_init = df_pos[df_pos["date"] < race_start]
df_pos_events = df_pos[df_pos["date"] >= race_start]

df_pos_init.to_csv(f"{STAGED_DIR}/positions_init.csv", index=False)
df_pos_events.to_csv(f"{STAGED_DIR}/positions.csv", index=False)
# ── 완료 요약 ─────────────────────────────────────────────────
print("\n" + "="*50)
print("✅ 전처리 완료")
print(f"저장 위치: {os.path.abspath(STAGED_DIR)}")


"""
df_nan = df_int[df_int['interval'].isna()]
print(df_nan.describe())
print(df_nan.groupby("driver_number").size())
print(df_nan['gap_to_leader'].describe())
print(df_nan["gap_to_leader"].value_counts().head(20))

df_int["gap_to_leader_f"] = pd.to_numeric(df_int["gap_to_leader"], errors="coerce")
df_int["gap_diff"] = df_int["gap_to_leader_f"].diff()

df_check = df_int[df_int["interval"].notna()].copy()
df_check["diff"] = (df_check["interval"] - df_check["gap_diff"]).abs()

print(df_check["diff"].describe())

# gap_to_leader float 변환
df_int["gap_to_leader_f"] = pd.to_numeric(df_int["gap_to_leader"], errors="coerce")
df_int["ts"] = pd.to_datetime(df_int["date"], format='ISO8601', utc=True)

# 전체 드라이버 수
all_drivers = df_int["driver_number"].nunique()
print(f"전체 드라이버 수: {all_drivers}")

# 드라이버 20명이 다 등장할 때까지를 한 그룹으로
# cumcount로 각 드라이버가 몇 번째 등장인지 추적
df_int["appearance"] = df_int.groupby("driver_number").cumcount()

# appearance가 같은 것끼리 그룹
# → 각 드라이버의 1번째 등장끼리, 2번째 등장끼리...
df_sorted = df_int.sort_values(["appearance", "gap_to_leader_f"])

# 그룹 안에서 gap 차이 계산
df_sorted["gap_diff"] = df_sorted.groupby("appearance")["gap_to_leader_f"].diff()

# 검증
df_check = df_sorted[df_sorted["interval"].notna()].copy()
df_check["diff"] = (df_check["interval"] - df_check["gap_diff"]).abs()
print(df_check["diff"].describe())

# 오차가 큰 행 확인
df_check["diff"] = (df_check["interval"] - df_check["gap_diff"]).abs()
outliers = df_check[df_check["diff"] > 5].copy()
print(f"오차 5초 이상: {len(outliers)}건")
print(outliers[["date", "driver_number", "interval", "gap_to_leader", "gap_diff", "diff"]].head(200).to_string())
"""
