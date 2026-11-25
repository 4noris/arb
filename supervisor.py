"""Run a project component continuously under the current Windows account."""
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent
if len(sys.argv) != 2 or sys.argv[1] not in {"backend", "tracker"}:
    raise SystemExit("Usage: python supervisor.py backend|tracker")

component = sys.argv[1]
command = ([sys.executable, "-m", "uvicorn", "app:app", "--host", "127.0.0.1", "--port", "8080"]
           if component == "backend" else [str(ROOT / "legacy" / "PositionsTracker64.exe")])
while True:
    try:
        subprocess.run(command, cwd=ROOT if component == "backend" else ROOT / "legacy", check=False)
    except OSError as exc:
        print(f"{component}: {exc}", flush=True)
    time.sleep(5 if component == "backend" else 30)
