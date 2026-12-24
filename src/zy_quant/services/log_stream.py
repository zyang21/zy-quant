from __future__ import annotations

import logging
import re
import threading
from collections import deque
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Deque, Dict, List, Optional

_SCHWAB_ACCOUNT_PATH_RE = re.compile(r"(/trader/v1/accounts/)[^/?\s'\"]+")
_LOG_LINE_RE = re.compile(
    r"^(?P<ts>\d{4}-\d{2}-\d{2}\s+\d{2}:\d{2}:\d{2})(?:[.,]\d+)?\s+"
    r"\[(?P<level>[A-Z]+)\]\s+(?P<module>[^:]+):\s*(?P<message>.*)$"
)


def mask_sensitive_log_text(text: str) -> str:
    return _SCHWAB_ACCOUNT_PATH_RE.sub(r"\1***", text)


class RingBufferLogHandler(logging.Handler):
    """
    Thread-safe structured backend log ring buffer for real-time Web Console streaming.
    Captures Python logging records across gateway, daemon, strategy, and risk modules.
    """

    def __init__(self, capacity: int = 300) -> None:
        super().__init__()
        self._buffer: Deque[Dict[str, Any]] = deque(maxlen=capacity)
        self._lock = threading.Lock()
        self._seq: int = 0

    @property
    def latest_id(self) -> int:
        with self._lock:
            return self._seq

    def emit(self, record: logging.LogRecord) -> None:
        try:
            msg = mask_sensitive_log_text(record.getMessage())
            ts = datetime.fromtimestamp(record.created, tz=timezone.utc).strftime(
                "%Y-%m-%d %H:%M:%S"
            )
            short_logger = record.name.replace("zy_quant.", "")
            with self._lock:
                self._seq += 1
                self._buffer.append(
                    {
                        "id": self._seq,
                        "timestamp": ts,
                        "level": record.levelname,
                        "module": short_logger,
                        "message": msg,
                    }
                )
        except Exception:
            self.handleError(record)

    def append_custom(self, level: str, module: str, message: str) -> None:
        ts = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
        self.append_structured(ts, level, module, message)

    def append_structured(self, timestamp: str, level: str, module: str, message: str) -> None:
        masked = mask_sensitive_log_text(message)
        short_mod = module.strip().replace("zy_quant.", "")
        with self._lock:
            self._seq += 1
            self._buffer.append(
                {
                    "id": self._seq,
                    "timestamp": timestamp,
                    "level": level.upper(),
                    "module": short_mod,
                    "message": masked,
                }
            )

    def query(
        self,
        since_id: int = 0,
        level: Optional[str] = None,
        limit: int = 150,
    ) -> List[Dict[str, Any]]:
        lvl = level.upper() if level and level.upper() != "ALL" else None
        with self._lock:
            items = [
                entry
                for entry in self._buffer
                if entry["id"] > since_id and (lvl is None or entry["level"] == lvl)
            ]
        return items[-limit:]


class OvernightLogTailer:
    """
    Rotation-safe `(st_ino, st_size)` incremental tailer for `logs/overnight.log`.
    Allows headless `com.zyquant.daemon` to own the sole `RotatingFileHandler` while
    `com.zyquant.web` streams daemon logs without multi-process rollover corruption.
    """

    def __init__(
        self,
        log_path: Path,
        ring_buffer: RingBufferLogHandler,
        seed_bytes: int = 65536,
    ) -> None:
        self.log_path = log_path
        self.ring_buffer = ring_buffer
        self.seed_bytes = max(1024, int(seed_bytes))
        self._lock = threading.Lock()
        self._inode: Optional[int] = None
        self._offset: int = 0
        self._partial_line: str = ""

    def _ingest_line(self, raw_line: str) -> None:
        line = raw_line.rstrip("\r\n")
        if not line:
            return
        match = _LOG_LINE_RE.match(line)
        if match:
            self.ring_buffer.append_structured(
                timestamp=match.group("ts"),
                level=match.group("level"),
                module=match.group("module"),
                message=match.group("message"),
            )
        else:
            ts = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
            self.ring_buffer.append_structured(
                timestamp=ts,
                level="INFO",
                module="daemon",
                message=line,
            )

    def _read_chunk(self, path: Path, start_offset: int, flush_partial: bool = False) -> tuple[int, int]:
        ingested = 0
        with open(path, "rb") as fh:
            fh.seek(start_offset)
            data = fh.read()
            new_offset = fh.tell()
        if not data:
            if flush_partial and self._partial_line:
                self._ingest_line(self._partial_line)
                self._partial_line = ""
                ingested += 1
            return new_offset, ingested

        text = self._partial_line + data.decode("utf-8", errors="replace")
        lines = text.splitlines(keepends=True)
        self._partial_line = ""
        for idx, line in enumerate(lines):
            is_last = idx == len(lines) - 1
            if is_last and not line.endswith(("\n", "\r")) and not flush_partial:
                self._partial_line = line
                break
            self._ingest_line(line)
            ingested += 1
        return new_offset, ingested

    def poll(self) -> int:
        with self._lock:
            if not self.log_path.exists():
                return 0
            try:
                st = self.log_path.stat()
            except OSError:
                return 0

            ingested = 0

            # Initial attach: seed tail window without flooding the ring buffer
            if self._inode is None:
                start_offset = max(0, st.st_size - self.seed_bytes)
                try:
                    with open(self.log_path, "rb") as fh:
                        fh.seek(start_offset)
                        if start_offset > 0:
                            fh.readline()  # discard partial leading line
                        effective_start = fh.tell()
                    self._offset, ingested = self._read_chunk(self.log_path, effective_start)
                    self._inode = st.st_ino
                except OSError:
                    return 0
                return ingested

            # Detect rollover (inode changed) or in-place truncation (size shrank)
            if st.st_ino != self._inode or st.st_size < self._offset:
                if st.st_ino != self._inode:
                    rotated = self.log_path.with_name(f"{self.log_path.name}.1")
                    if rotated.exists():
                        try:
                            rot_st = rotated.stat()
                            if rot_st.st_ino == self._inode and rot_st.st_size >= self._offset:
                                _, rot_count = self._read_chunk(
                                    rotated, self._offset, flush_partial=True
                                )
                                ingested += rot_count
                        except OSError:
                            pass
                self._inode = st.st_ino
                self._offset = 0
                self._partial_line = ""

            if st.st_size > self._offset:
                try:
                    self._offset, new_count = self._read_chunk(self.log_path, self._offset)
                    ingested += new_count
                except OSError:
                    return ingested

            return ingested
