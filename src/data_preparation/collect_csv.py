"""
2024 스페인 GP 데이터 수집기 (FastF1) - v2
변경사항:
- laps에 LapStartDate 추가 (lap_events 타임스탬프용)
- DriverNumber 컬럼 명시적 포함
"""
 
import fastf1
import pandas as pd
import os
 
OUTPUT_DIR = "./data/raw"
CACHE_DIR  = "./data/cache"
 
os.makedirs(OUTPUT_DIR, exist_ok=True)
os.makedirs(CACHE_DIR,  exist_ok=True)
 
fastf1.Cache.enable_cache(CACHE_DIR)
 
print("세션 로드 중...")
session = fastf1.get_session(2024, 'Spain', 'R')
session.load(telemetry=True, laps=True, weather=True)
print("로드 완료\n")
 
# ── 1. 결과 ───────────────────────────────────────────────────
print("[1/6] 결과")
results = session.results[[
    'DriverNumber', 'Abbreviation', 'TeamName',
    'GridPosition', 'Position', 'Status', 'Points'
]].copy()
results.to_csv(f"{OUTPUT_DIR}/results.csv", index=False)
print(results.to_string(index=False))
 
# ── 2. 랩 데이터 (LapStartDate 추가) ─────────────────────────
print("\n[2/6] 랩 데이터")
laps = session.laps[[
    'Driver', 'DriverNumber', 'LapNumber', 'LapTime',
    'Sector1Time', 'Sector2Time', 'Sector3Time',
    'Compound', 'TyreLife', 'FreshTyre',
    'PitInTime', 'PitOutTime',
    'LapStartDate',    # ← 추가: 랩 시작 절대시각 (lap_events 타임스탬프용)
    'TrackStatus', 'IsAccurate'
]].copy()
laps['LapTime_s']     = laps['LapTime'].dt.total_seconds()
laps['Sector1Time_s'] = laps['Sector1Time'].dt.total_seconds()
laps['Sector2Time_s'] = laps['Sector2Time'].dt.total_seconds()
laps['Sector3Time_s'] = laps['Sector3Time'].dt.total_seconds()
laps.to_csv(f"{OUTPUT_DIR}/laps.csv", index=False)
print(f"  {len(laps)}행 저장")
print(f"  컬럼: {list(laps.columns)}")
 
# 피트스탑 랩 확인
pit_laps = laps[laps['PitInTime'].notna()][['Driver','DriverNumber','LapNumber','Compound','TyreLife']]
print(f"\n  피트스탑 감지: {len(pit_laps)}건")
print(pit_laps.to_string(index=False))
 
# ── 3. 텔레메트리 ─────────────────────────────────────────────
print("\n[3/6] 텔레메트리 (VER / NOR / PIA)")
telemetry_frames = []
 
for driver in ['VER', 'NOR', 'PIA']:
    print(f"  {driver} 수집 중...")
    driver_laps = session.laps.pick_drivers(driver).pick_accurate()
    for _, lap in driver_laps.iterrows():
        try:
            tel = lap.get_telemetry()
            tel['Driver']       = driver
            # DriverNumber 매핑
            tel['DriverNumber'] = int(lap['DriverNumber'])
            tel['LapNumber']    = lap['LapNumber']
            tel['Compound']     = lap['Compound']
            telemetry_frames.append(tel)
        except Exception:
            pass
 
df_tel = pd.concat(telemetry_frames, ignore_index=True)
keep_cols = ['Date', 'Driver', 'DriverNumber', 'LapNumber', 'Compound',
             'Speed', 'RPM', 'Throttle', 'Brake', 'nGear', 'DRS',
             'X', 'Y', 'Z', 'Distance', 'Time']
df_tel = df_tel[[c for c in keep_cols if c in df_tel.columns]]
df_tel.to_csv(f"{OUTPUT_DIR}/telemetry_top3.csv", index=False)
print(f"  저장 완료 → {len(df_tel):,}행 x {len(df_tel.columns)}열")
print(f"  DriverNumber 샘플: {df_tel['DriverNumber'].unique()}")
 
# ── 4. 날씨 ───────────────────────────────────────────────────
print("\n[4/6] 날씨")
weather = session.weather_data.copy()
weather.to_csv(f"{OUTPUT_DIR}/weather.csv", index=False)
print(f"  {len(weather)}행")
 
# ── 5. 트랙 상태 ───────────────────────────────────────────────
print("\n[5/6] 트랙 상태")
track_status = session.track_status.copy()
track_status.to_csv(f"{OUTPUT_DIR}/track_status.csv", index=False)
print(track_status.to_string(index=False))
 
# ── 6. 스틴트 요약 ─────────────────────────────────────────────
print("\n[6/6] 스틴트 요약")
stint_summary = []
for driver in session.laps['Driver'].unique():
    d_laps = session.laps.pick_drivers(driver).sort_values('LapNumber')
    stint = 1
    prev_compound = None
    for _, lap in d_laps.iterrows():
        if lap['Compound'] != prev_compound and prev_compound is not None:
            stint += 1
        stint_summary.append({
            'Driver':       driver,
            'DriverNumber': int(lap['DriverNumber']),
            'LapNumber':    lap['LapNumber'],
            'Stint':        stint,
            'Compound':     lap['Compound'],
            'TyreLife':     lap['TyreLife'],
            'LapTime_s':    lap['LapTime'].total_seconds() if pd.notna(lap['LapTime']) else None,
        })
        prev_compound = lap['Compound']
 
df_stints = pd.DataFrame(stint_summary)
df_stints.to_csv(f"{OUTPUT_DIR}/stints.csv", index=False)
print(f"  {len(df_stints)}행 저장")
 
# ── 완료 ──────────────────────────────────────────────────────
print("\n" + "="*50)
print("✅ 수집 완료")
for f in sorted(os.listdir(OUTPUT_DIR)):
    path = os.path.join(OUTPUT_DIR, f)
    kb = os.path.getsize(path) / 1024
    print(f"  {f:<30} {kb:>8.1f} KB")
 