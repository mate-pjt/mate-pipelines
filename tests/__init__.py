from pathlib import Path
import sys


PROJECT_ROOT = Path(__file__).resolve().parents[1]
PLUGINS_PATH = PROJECT_ROOT / "plugins"

if PLUGINS_PATH.exists():
    sys.path.insert(0, str(PLUGINS_PATH))
