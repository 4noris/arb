from pathlib import Path

ROOT = Path(__file__).resolve().parent
CONFIG = ROOT / "config"
DATA = ROOT / "data"
STATIC = ROOT / "static"
for directory in (CONFIG, DATA):
    directory.mkdir(exist_ok=True)
