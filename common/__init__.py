import os
from pathlib import Path

try:
    import tzdata

    os.environ.setdefault("TZDIR", str(Path(tzdata.__file__).parent / "zoneinfo"))
except ImportError:
    pass
