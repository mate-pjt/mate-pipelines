import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
COMPONENTS_PATH = PROJECT_ROOT / "components"

if COMPONENTS_PATH.exists():
    sys.path.insert(0, str(COMPONENTS_PATH))
