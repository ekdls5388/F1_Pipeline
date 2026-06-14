"""
데이터 품질 검사 (EDA)
- 결측치, 이상값, 노이즈 얼마나 있는지 확인
실행: python notebooks/eda.py
"""
 
import pandas as pd
import numpy as np
import os
 
RAW_DIR = "./data/raw"
 
def section(title):
    print(f"\n{'='*55}")
    print(f"  {title}")
    print(f"{'='*55}")
 
def null_report(df, label):
    nulls = df.isnull().sum()
    nulls = nulls[nulls > 0]
    if len(nulls) == 0:
        print(f"  결측치 없음")
    else:
        for col, cnt in nulls.items():
            pct = cnt / len(df) * 100
            print(f"  {col:<25} {cnt:>6,}건  ({pct:.1f}%)")
 
# ════════════════════════════════════════════════════════
section("1. TELEMETRY")
# ════════════════════════════════════════════════════════
tel_file = "telemetry_all.csv" if os.path.exists(f"{RAW_DIR}/telemetry_all.csv") else "telemetry_top3.csv"
df_tel = pd.read_csv(f"{RAW_DIR}/{tel_file}")

print(df_tel.isnull().sum())
print(df_tel.groupby("DriverNumber").size()) 
print(df_tel.groupby("LapNumber").size())
print(df_tel[["Speed", "RPM", "Throttle", "nGear", "DRS"]].describe().round(1))

# ════════════════════════════════════════════════════════
section("2. LAPS")
# ════════════════════════════════════════════════════════
df_laps = pd.read_csv(f"{RAW_DIR}/laps.csv")
print(f"\n{len(df_laps):,}행 x {df_laps.shape[1]}열")
print(f"드라이버: {df_laps['Driver'].nunique()}명 | 총 랩: {len(df_laps)}")
 
print("\n[결측치]")
null_report(df_laps, "laps")
 
print("\n[이상값]")
inaccurate    = (df_laps["IsAccurate"] == False).sum()
no_laptime    = df_laps["LapTime_s"].isna().sum()
no_startdate  = df_laps["LapStartDate"].isna().sum() if "LapStartDate" in df_laps.columns else "컬럼없음"
no_compound   = df_laps["Compound"].isna().sum()
pit_in_count  = df_laps["PitInTime"].notna().sum()
 
print(f"  IsAccurate = False     {inaccurate:>6,}건  ({inaccurate/len(df_laps)*100:.1f}%)")
print(f"  LapTime_s = NaN        {no_laptime:>6,}건  ({no_laptime/len(df_laps)*100:.1f}%)")
print(f"  LapStartDate = NaN     {no_startdate if isinstance(no_startdate, str) else f'{no_startdate:>6,}건  ({no_startdate/len(df_laps)*100:.1f}%)'}")
print(f"  Compound = NaN         {no_compound:>6,}건  ({no_compound/len(df_laps)*100:.1f}%)")
print(f"  PitInTime 있는 랩      {pit_in_count:>6,}건  (피트스탑)")
 
print("\n[랩타임 분포]")
print(df_laps["LapTime_s"].describe().round(2).to_string())
 
# ════════════════════════════════════════════════════════
section("3. INTERVALS")
# ════════════════════════════════════════════════════════
df_int = pd.read_csv(f"{RAW_DIR}/intervals.csv")
print(f"\n{len(df_int):,}행 x {df_int.shape[1]}열")
 
print("\n[결측치]")
null_report(df_int, "intervals")
 
print("\n[이상값]")
int_nan      = df_int["interval"].isna().sum()
gap_non_num  = pd.to_numeric(df_int["gap_to_leader"], errors="coerce").isna().sum()
gap_lapped   = df_int["gap_to_leader"].astype(str).str.contains("L", na=False).sum()
 
print(f"  interval = NaN         {int_nan:>6,}건  ({int_nan/len(df_int)*100:.1f}%)")
print(f"  gap_to_leader 숫자변환 실패  {gap_non_num:>6,}건  ({gap_non_num/len(df_int)*100:.1f}%)")
print(f"  gap_to_leader 'XL' 형태     {gap_lapped:>6,}건  ({gap_lapped/len(df_int)*100:.1f}%)")
 
print("\n[gap_to_leader 샘플 (비숫자)]")
non_numeric = df_int[pd.to_numeric(df_int["gap_to_leader"], errors="coerce").isna()]
print(non_numeric["gap_to_leader"].value_counts().head(10).to_string())
 
# ════════════════════════════════════════════════════════
section("4. RACE CONTROL")
# ════════════════════════════════════════════════════════
df_rc = pd.read_csv(f"{RAW_DIR}/race_control.csv")
print(f"\n{len(df_rc):,}행 x {df_rc.shape[1]}열")
 
print("\n[결측치]")
null_report(df_rc, "race_control")
 
print("\n[category 분포]")
print(df_rc["category"].value_counts().to_string())
 
print("\n[flag 분포]")
print(df_rc["flag"].value_counts().to_string())
 
# ════════════════════════════════════════════════════════
section("요약")
# ════════════════════════════════════════════════════════
print(f"""
처리 필요 항목:
  telemetry  Speed<10          {speed_low:,}건
  telemetry  RPM=0             {rpm_zero:,}건
  telemetry  X=0&Y=0           {xy_zero:,}건
  telemetry  LapNumber=NaN     {lap_nan:,}건
  laps       IsAccurate=False  {inaccurate:,}건
  laps       LapTime_s=NaN     {no_laptime:,}건
  intervals  interval=NaN      {int_nan:,}건
  intervals  gap 비숫자         {gap_non_num:,}건
""")
 