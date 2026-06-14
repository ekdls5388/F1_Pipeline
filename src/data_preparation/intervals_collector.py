"""
2024 스페인 GP - intervals 수집기 (OpenF1)
session_key: 9539 (스페인 GP)
- 전체 드라이버 대상
"""
 
import requests
import pandas as pd
import os
import time
 
SESSION_KEY = 9539
BASE_URL    = "https://api.openf1.org/v1"
OUTPUT_DIR  = "./data/raw"
 
os.makedirs(OUTPUT_DIR, exist_ok=True)
 
print(f"intervals 수집 중... (session_key={SESSION_KEY})")
start = time.time()
 
resp = requests.get(
    f"{BASE_URL}/intervals",
    params={"session_key": SESSION_KEY},
    timeout=60
)
resp.raise_for_status()
data = resp.json()
 
elapsed = time.time() - start
print(f"  {len(data):,}건 ({elapsed:.1f}s)")
 
df = pd.DataFrame(data)
df.to_csv(f"{OUTPUT_DIR}/intervals.csv", index=False)
 
print(f"  저장 완료 → {df.shape[0]:,}행 x {df.shape[1]}열")
print(f"  컬럼: {list(df.columns)}")
print(f"  드라이버: {sorted(df['driver_number'].unique())}")
print(f"\n샘플 (상위 5행):")
print(df.head().to_string(index=False))
 