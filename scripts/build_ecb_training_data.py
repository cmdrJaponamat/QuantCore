"""Compatibility entry point for scripts.research.build_ecb_training_data."""

import sys
from pathlib import Path

if __name__ == "__main__":
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from scripts.research import build_ecb_training_data

if __name__ == "__main__":
    raise SystemExit(build_ecb_training_data.main())
else:
    sys.modules[__name__] = build_ecb_training_data
