"""
장애 주입 테스트 공통 인프라.
- Consumer 프로세스 기동/강제종료
- 로그 패턴 대기 및 검색
- Docker 컨테이너 제어
"""

import os
import re
import subprocess
import time
from dataclasses import dataclass, field
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent.parent
PYTHON       = str(PROJECT_ROOT / "venv" / "Scripts" / "python.exe")

LOG_A = PROJECT_ROOT / "logs" / "consumer_a.log"
LOG_B = PROJECT_ROOT / "logs" / "consumer_b.log"
LOG_C = PROJECT_ROOT / "logs" / "consumer_c.log"
DW_DIR = PROJECT_ROOT / "dw" / "live"


@dataclass
class TestResult:
    name: str
    passed: bool
    detail: str
    duration_s: float = 0.0
    expected_fail: bool = False  # Phase 2 전에 실패가 예상되는 항목


class ScenarioRunner:

    def start(
        self,
        script: str,
        env: dict = None,
        wait_log: Path = None,
        wait_pat: str = None,
        wait_timeout: float = 25.0,
    ) -> subprocess.Popen:
        """Consumer를 서브프로세스로 기동. wait_pat이 로그에 나타날 때까지 대기."""
        merged = {**os.environ, "USE_REDIS": "false", **(env or {})}
        proc = subprocess.Popen(
            [PYTHON, str(PROJECT_ROOT / script)],
            cwd=str(PROJECT_ROOT),
            env=merged,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        if wait_log and wait_pat:
            if not self.wait_log(wait_log, wait_pat, wait_timeout):
                proc.kill()
                raise RuntimeError(f"Consumer 시작 타임아웃 ({wait_timeout}s): {wait_pat!r}")
        return proc

    def kill(self, *procs: subprocess.Popen) -> None:
        """즉시 강제 종료 (Windows TerminateProcess = SIGKILL 동급)"""
        for p in procs:
            try:
                p.kill()
                p.wait(timeout=5)
            except Exception:
                pass

    def wait_log(self, path: Path, pattern: str, timeout: float = 15.0) -> bool:
        """로그 파일에서 패턴이 나타날 때까지 대기."""
        deadline = time.time() + timeout
        while time.time() < deadline:
            try:
                if re.search(pattern, path.read_text(encoding="utf-8", errors="ignore")):
                    return True
            except FileNotFoundError:
                pass
            time.sleep(0.3)
        return False

    def grep(self, path: Path, pattern: str) -> list[str]:
        try:
            return [l for l in path.read_text(encoding="utf-8", errors="ignore").splitlines()
                    if re.search(pattern, l)]
        except FileNotFoundError:
            return []

    def count(self, path: Path, pattern: str) -> int:
        return len(self.grep(path, pattern))

    def clear(self, *paths: Path) -> None:
        for p in paths:
            p.parent.mkdir(parents=True, exist_ok=True)
            p.write_text("", encoding="utf-8")

    def csv_row_count(self) -> int:
        total = 0
        for f in DW_DIR.glob("telemetry_*.csv"):
            try:
                lines = f.read_text(encoding="utf-8", errors="ignore").splitlines()
                total += max(0, len(lines) - 1)  # 헤더 제외
            except Exception:
                pass
        return total

    def docker_stop(self, container: str) -> None:
        subprocess.run(["docker", "stop", "-t", "5", container],
                       capture_output=True, timeout=30)

    def docker_start(self, container: str) -> None:
        subprocess.run(["docker", "start", container],
                       capture_output=True, timeout=30)

    def docker_exec(self, container: str, *cmd: str) -> str:
        r = subprocess.run(["docker", "exec", container, *cmd],
                           capture_output=True, text=True, timeout=15)
        return r.stdout + r.stderr

    def ok(self, name: str, detail: str, t0: float,
           expected_fail: bool = False) -> TestResult:
        return TestResult(name, True, detail, round(time.time() - t0, 1), expected_fail)

    def fail(self, name: str, detail: str, t0: float,
             expected_fail: bool = False) -> TestResult:
        return TestResult(name, False, detail, round(time.time() - t0, 1), expected_fail)
