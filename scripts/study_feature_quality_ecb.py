"""Compatibility entry point for scripts.research.study_feature_quality_ecb."""

import sys
from pathlib import Path

if __name__ == "__main__":
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from scripts.research import study_feature_quality_ecb

if __name__ == "__main__":
    raise SystemExit(study_feature_quality_ecb.main())
else:
    sys.modules[__name__] = study_feature_quality_ecb
