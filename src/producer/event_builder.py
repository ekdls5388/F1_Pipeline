"""
FastTrack F1 - 이벤트 빌더
CSV → events 리스트 생성 후 pickle로 저장
재실행 시 pickle 파일이 있으면 로드 (CSV 재처리 스킵)

실행: python event_builder.py
"""

import pandas as pd
import pickle
import os

STAGED_DIR  = "./data/staged"
EVENTS_FILE = "./data/events.pkl"

def build_events():
    print("데이터 로드 중...")
    df_tel            = pd.read_csv(f"{STAGED_DIR}/telemetry.csv")
    df_laps           = pd.read_csv(f"{STAGED_DIR}/laps.csv")
    df_intervals      = pd.read_csv(f"{STAGED_DIR}/intervals.csv")
    df_rc             = pd.read_csv(f"{STAGED_DIR}/race_control.csv")
    df_positions      = pd.read_csv(f"{STAGED_DIR}/positions.csv")
    df_positions_init = pd.read_csv(f"{STAGED_DIR}/positions_init.csv")

    print(f"  텔레메트리: {len(df_tel):,}행")
    print(f"  랩:         {len(df_laps):,}행")
    print(f"  intervals:  {len(df_intervals):,}행")
    print(f"  race_ctrl:  {len(df_rc)}행")
    print(f"  positions:  {len(df_positions)}행")

    # 타임스탬프 파싱
    df_tel["Date"]          = pd.to_datetime(df_tel["Date"], utc=True)
    df_laps["LapStartDate"] = pd.to_datetime(df_laps["LapStartDate"], utc=True, errors="coerce")
    df_laps["PitInTime"]    = pd.to_datetime(df_laps["PitInTime"], utc=True, errors="coerce")
    df_laps["PitOutTime"]   = pd.to_datetime(df_laps["PitOutTime"], utc=True, errors="coerce")
    df_intervals["date"]    = pd.to_datetime(df_intervals["date"], utc=True, errors="coerce")
    df_rc["date"]           = pd.to_datetime(df_rc["date"], utc=True, errors="coerce")
    df_positions["date"]    = pd.to_datetime(df_positions["date"], utc=True, errors="coerce")

    race_start = df_tel["Date"].min()
    print(f"\n  race_start: {race_start}")

    before = len(df_intervals)
    df_intervals = df_intervals[df_intervals["date"] >= race_start]
    print(f"  intervals race_start 이전 제거: {before - len(df_intervals)}건 스킵")

    # 이벤트 통합
    print("\n이벤트 통합 중...")
    events = []

    # 1. 텔레메트리
    for _, row in df_tel.iterrows():
        events.append({
            "ts":    row["Date"],
            "topic": "telemetry",
            "key":   int(row["DriverNumber"]),
            "value": {
                "driver_number": int(row["DriverNumber"]),
                "timestamp":     str(row["Date"]),
                "lap_number":    int(row["LapNumber"])           if pd.notna(row["LapNumber"])    else 0,
                "speed":         round(float(row["Speed"]), 2)   if pd.notna(row["Speed"])        else None,
                "rpm":           round(float(row["RPM"]), 1)     if pd.notna(row["RPM"])          else None,
                "throttle":      round(float(row["Throttle"]), 1)if pd.notna(row["Throttle"])     else None,
                "brake":         bool(row["Brake"]),
                "gear":          int(row["nGear"])               if pd.notna(row["nGear"])        else None,
                "drs":           int(row["DRS"])                 if pd.notna(row["DRS"])          else None,
                "x":             round(float(row["X"]), 3)       if pd.notna(row["X"])            else None,
                "y":             round(float(row["Y"]), 3)       if pd.notna(row["Y"])            else None,
                "distance":      round(float(row["Distance"]), 3)if pd.notna(row["Distance"])     else None,
            }
        })

    # 2. 랩 이벤트
    skipped = 0
    for _, row in df_laps.iterrows():
        lap_start = row.get("LapStartDate")
        lap_time = row.get("LapTime_s")
        if pd.isna(lap_start) or pd.isna(lap_time):
            skipped += 1
            continue
        ts = lap_start + pd.Timedelta(seconds=float(lap_time))
        events.append({
            "ts":    ts,
            "topic": "lap_events",
            "key":   int(row["DriverNumber"]),
            "value": {
                "driver_number": int(row["DriverNumber"]),
                "timestamp":     str(ts),
                "lap_number":    int(row["LapNumber"])       if pd.notna(row["LapNumber"])     else None,
                "lap_time_s":    float(row["LapTime_s"])     if pd.notna(row["LapTime_s"])     else None,
                "sector1_s":     float(row["Sector1Time_s"]) if pd.notna(row["Sector1Time_s"]) else None,
                "sector2_s":     float(row["Sector2Time_s"]) if pd.notna(row["Sector2Time_s"]) else None,
                "sector3_s":     float(row["Sector3Time_s"]) if pd.notna(row["Sector3Time_s"]) else None,
                "compound":      str(row["Compound"])        if pd.notna(row["Compound"])      else None,
                "tyre_life":     int(row["TyreLife"])        if pd.notna(row["TyreLife"])      else None,
                "fresh_tyre":    bool(row["FreshTyre"]),
                "is_accurate":   bool(row["IsAccurate"]),
                "pit_in":        pd.notna(row["PitInTime"]),
                "pit_out":       pd.notna(row["PitOutTime"]),
            }
        })
    print(f"  lap_events: {len([e for e in events if e['topic']=='lap_events'])}건 (스킵: {skipped}건)")

    # 3. intervals
    for _, row in df_intervals.iterrows():
        if pd.isna(row["date"]):
            continue
        events.append({
            "ts":    row["date"],
            "topic": "intervals",
            "key":   int(row["driver_number"]),
            "value": {
                "driver_number":   int(row["driver_number"]),
                "timestamp":       str(row["date"]),
                "interval":        float(row["interval"])        if pd.notna(row["interval"])        else None,
                "gap_to_leader_s": float(row["gap_to_leader_s"]) if pd.notna(row["gap_to_leader_s"]) else None,
                "lapped":          bool(row["lapped"]),
            }
        })

    # 4. race_control
    for _, row in df_rc.iterrows():
        if pd.isna(row["date"]):
            continue
        events.append({
            "ts":    row["date"],
            "topic": "race_control",
            "key":   "race_control",
            "value": {
                "timestamp":  str(row["date"]),
                "lap_number": int(row["lap_number"]) if pd.notna(row["lap_number"]) else None,
                "category":   str(row["category"])   if pd.notna(row["category"])   else None,
                "flag":       str(row["flag"])        if pd.notna(row["flag"])       else None,
                "scope":      str(row["scope"])       if pd.notna(row["scope"])      else None,
                "sector":     float(row["sector"])    if pd.notna(row["sector"])     else None,
                "message":    str(row["message"])     if pd.notna(row["message"])    else None,
            }
        })

    # 5. positions 이벤트
    for _, row in df_positions.iterrows():
        if pd.isna(row["date"]):
            continue
        events.append({
            "ts":    row["date"],
            "topic": "positions",
            "key":   int(row["driver_number"]),
            "value": {
                "driver_number": int(row["driver_number"]) if pd.notna(row["driver_number"]) else None,
                "position":      int(row["position"])      if pd.notna(row["position"])      else None,
                "timestamp":     str(row["date"]),
                "is_init":       False,
            }
        })

    # 타임스탬프 정렬
    events.sort(key=lambda e: e["ts"])

    # positions 초기값 끼워넣기 (맨 앞 - 2분)
    init_ts = events[0]["ts"] - pd.Timedelta(minutes=2)
    for _, row in df_positions_init.iterrows():
        if pd.isna(row["date"]):
            continue
        events.append({
            "ts":    init_ts,
            "topic": "positions",
            "key":   int(row["driver_number"]),
            "value": {
                "driver_number": int(row["driver_number"]) if pd.notna(row["driver_number"]) else None,
                "position":      int(row["position"])      if pd.notna(row["position"])      else None,
                "timestamp":     str(row["date"]),
                "is_init":       True,
            }
        })

    # 재정렬
    events.sort(key=lambda e: e["ts"])

    # 통계
    by_topic = {}
    for e in events:
        by_topic[e["topic"]] = by_topic.get(e["topic"], 0) + 1

    print(f"\n총 이벤트: {len(events):,}건")
    for t, c in by_topic.items():
        print(f"  {t:<15} {c:,}건")

    return events


def load_or_build():
    if os.path.exists(EVENTS_FILE):
        print(f"캐시 파일 발견 → 로드 중... ({EVENTS_FILE})")
        with open(EVENTS_FILE, "rb") as f:
            events = pickle.load(f)
        print(f"  로드 완료: {len(events):,}건")
        return events

    print("캐시 없음 → 새로 빌드...")
    events = build_events()

    os.makedirs("./data", exist_ok=True)
    with open(EVENTS_FILE, "wb") as f:
        pickle.dump(events, f)
    print(f"\n  캐시 저장 완료: {EVENTS_FILE}")
    return events


if __name__ == "__main__":
    events = load_or_build()
    print(f"\n✅ 완료: {len(events):,}건")