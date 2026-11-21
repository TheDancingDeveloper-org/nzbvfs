"""Entry point for ``python -m nzbvfs_bench``."""

from __future__ import annotations

import sys

from nzbvfs_bench.cli import main

if __name__ == "__main__":
    sys.exit(main())
