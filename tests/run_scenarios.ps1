# run_scenarios.ps1
#
# FastTrack F1 에러 대응 테스트 시나리오 실행 스크립트
#
# 사전 조건:
#   1. Docker 클러스터 실행 중: docker-compose up -d
#   2. 토픽 초기화: python src/set_up/setup_topics.py
#   3. Consumer들 실행 중 (별도 창):
#       .\start_telemetry.bat   (Consumer A)
#       .\start_strategy.bat    (Consumer B)
#       .\start_gap.bat         (Consumer C)
#
# 사용법:
#   .\tests\run_scenarios.ps1              # 전체 시나리오
#   .\tests\run_scenarios.ps1 -Only bad    # bad_json 시나리오만
#   .\tests\run_scenarios.ps1 -Only drop   # sensor_drop 시나리오만
#   .\tests\run_scenarios.ps1 -Only eps    # high_eps 시나리오만

param(
    [string]$Only = "all",
    [int]$Speed   = 10
)

$env:SPEED = "$Speed"
$LOGS      = "logs"
$SEP       = "=" * 60

function Write-Header($title) {
    Write-Host "`n$SEP" -ForegroundColor Cyan
    Write-Host "  $title" -ForegroundColor Cyan
    Write-Host "$SEP" -ForegroundColor Cyan
}

function Check-LogKeyword($logFile, $keyword, $description) {
    if (-not (Test-Path $logFile)) {
        Write-Host "  [SKIP] $logFile 없음" -ForegroundColor DarkYellow
        return
    }
    $hits = Select-String -Path $logFile -Pattern $keyword -Quiet
    if ($hits) {
        Write-Host "  [PASS] $description" -ForegroundColor Green
    } else {
        Write-Host "  [FAIL] $description — '$keyword' 미발견 in $logFile" -ForegroundColor Red
    }
}

function Check-DWFile() {
    $dwFiles = Get-ChildItem "dw\live\*.csv" -ErrorAction SilentlyContinue
    if ($dwFiles.Count -gt 0) {
        $latest   = $dwFiles | Sort-Object LastWriteTime -Descending | Select-Object -First 1
        $lineCount = (Get-Content $latest.FullName | Measure-Object -Line).Lines
        Write-Host "  [PASS] DW 파일 존재: $($latest.Name) ($lineCount 행)" -ForegroundColor Green
    } else {
        Write-Host "  [FAIL] dw\live\ 에 CSV 없음" -ForegroundColor Red
    }
}

# ─── 시나리오 1: Bad JSON ──────────────────────────────────────
if ($Only -eq "all" -or $Only -eq "bad") {
    Write-Header "시나리오 C: Bad JSON 파싱 에러 대응"
    Write-Host "  발행: 정상 5건 + 비정상 5건 + 정상 5건" -ForegroundColor Yellow

    python tests\scenario_bad_json.py

    Write-Host "`n  Consumer A 로그 검증 (3초 대기)..." -ForegroundColor Yellow
    Start-Sleep -Seconds 3

    Check-LogKeyword "$LOGS\consumer_a.log" "파싱 실패 skip"    "Consumer A: 파싱 실패 skip 처리"
    Check-LogKeyword "$LOGS\consumer_a.log" "skip_parse"         "Consumer A: skip_parse 카운터 출력"
    # Consumer가 죽지 않았으면 처리 건수가 계속 증가했을 것
    Write-Host "  수동 확인: Consumer A 창이 살아있는지 직접 확인" -ForegroundColor DarkYellow
}

# ─── 시나리오 2: Sensor Drop (동적 타임아웃) ───────────────────
if ($Only -eq "all" -or $Only -eq "drop") {
    Write-Header "시나리오 A+E: 센서 단절 + 동적 랩 타임아웃"
    Write-Host "  SPEED=${Speed}x | 드라이버 1번 4~7랩 신호 단절" -ForegroundColor Yellow
    Write-Host "  예상 타임아웃: $(90 * 0.20 / $Speed)초 wall-clock" -ForegroundColor Yellow

    python tests\scenario_sensor_drop.py

    $waitSec = [int]([Math]::Ceiling(90 * 0.20 / $Speed)) + 3
    Write-Host "`n  타임아웃 대기 ($waitSec초)..." -ForegroundColor Yellow
    Start-Sleep -Seconds $waitSec

    Check-LogKeyword "$LOGS\consumer_b.log" "Lap timeout driver=1"  "Consumer B: driver=1 타임아웃 감지"
    Check-LogKeyword "$LOGS\consumer_b.log" "결측치 처리"             "Consumer B: 결측치 처리 로그"
    Write-Host "  수동 확인: 타임아웃 후 driver=1 정상 처리 재개 여부" -ForegroundColor DarkYellow
}

# ─── 시나리오 3: High EPS + DW flush ──────────────────────────
if ($Only -eq "all" -or $Only -eq "eps") {
    Write-Header "시나리오 D: 고속 EPS — DW flush + 다운샘플링 검증"
    Write-Host "  5,000건 빠른 발행 → DW 전량 저장 + Redis 1/5 저장" -ForegroundColor Yellow

    python tests\scenario_high_eps.py 5000

    Write-Host "`n  Consumer A flush 대기 (15초)..." -ForegroundColor Yellow
    Start-Sleep -Seconds 15

    Check-LogKeyword "$LOGS\consumer_a.log" "DW flush"         "Consumer A: DW flush 발생"
    Check-LogKeyword "$LOGS\consumer_a.log" "skip_parse=0"     "Consumer A: 파싱 에러 없음"
    Check-DWFile
}

# ─── 최종 요약 ────────────────────────────────────────────────
Write-Header "테스트 완료"
Write-Host "  전체 로그 위치: $LOGS\" -ForegroundColor White
Write-Host "  DW 파일 위치:   dw\live\" -ForegroundColor White
Write-Host ""
Write-Host "  추가 수동 검증:" -ForegroundColor White
Write-Host "    - Kafka UI (http://localhost:8989): 토픽 오프셋 확인" -ForegroundColor White
Write-Host "    - Redis: docker exec fasttrack-redis redis-cli HGET driver:44 speed" -ForegroundColor White
Write-Host "    - DLQ:   logs\producer_dlq.jsonl (프로듀서 전송 실패 기록)" -ForegroundColor White
