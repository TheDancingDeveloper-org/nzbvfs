"""Read-only positional reader over one file (design sections 3.2 and 3.8)."""

from __future__ import annotations

import os
from typing import Protocol

from nzbvfs_bench.safety import assert_read_only

READ_FLAGS = os.O_RDONLY


class Reader(Protocol):
    """What a stream needs from a file: its size and positional reads."""

    size: int

    def pread(self, offset: int, size: int) -> bytes: ...

    def close(self) -> None: ...


class FileReader:
    """os.pread over a descriptor opened O_RDONLY. Nothing is ever written."""

    def __init__(self, path: str) -> None:
        assert_read_only(READ_FLAGS)
        self.path = path
        self._fd = os.open(path, READ_FLAGS)
        try:
            self.size = os.fstat(self._fd).st_size
        except OSError:
            os.close(self._fd)
            self._fd = -1
            raise

    def pread(self, offset: int, size: int) -> bytes:
        return os.pread(self._fd, size, offset)

    def close(self) -> None:
        if self._fd >= 0:
            os.close(self._fd)
            self._fd = -1
