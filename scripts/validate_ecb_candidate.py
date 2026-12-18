"""Compatibility entry point for scripts.research.validate_ecb_candidate."""

import sys
from pathlib import Path

if __name__ == "__main__":
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from scripts.research import validate_ecb_candidate

if __name__ == "__main__":
    raise SystemExit(validate_ecb_candidate.main())
else:
    sys.modules[__name__] = validate_ecb_candidate
