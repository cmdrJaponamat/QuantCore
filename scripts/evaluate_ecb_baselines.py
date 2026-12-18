"""Compatibility entry point for scripts.research.evaluate_ecb_baselines."""

import sys
from pathlib import Path

if __name__ == "__main__":
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from scripts.research import evaluate_ecb_baselines

if __name__ == "__main__":
    raise SystemExit(evaluate_ecb_baselines.main())
else:
    sys.modules[__name__] = evaluate_ecb_baselines
