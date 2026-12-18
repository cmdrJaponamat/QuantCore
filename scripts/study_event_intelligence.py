"""Compatibility entry point for scripts.archive.study_event_intelligence."""

import sys
from pathlib import Path

if __name__ == "__main__":
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from scripts.archive import study_event_intelligence

if __name__ == "__main__":
    raise SystemExit(study_event_intelligence.main())
else:
    sys.modules[__name__] = study_event_intelligence
