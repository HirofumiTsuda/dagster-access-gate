import sys
from typing import Protocol, TextIO

from dagster_access_gate.record import AuditEvent


class AuditLog(Protocol):
    def emit(self, event: AuditEvent) -> None: ...


class StdoutAuditLog:
    """One JSON object per line on stdout: the collector and the store are not the gate's business."""

    def __init__(self, stream: TextIO | None = None) -> None:
        # Looked up at each write when not given, so that a test can capture it.
        self._stream = stream

    def emit(self, event: AuditEvent) -> None:
        stream = self._stream or sys.stdout
        # One write for the line and its overflow lines: they stay together.
        stream.write("".join(line + "\n" for line in event.to_lines()))
        stream.flush()
