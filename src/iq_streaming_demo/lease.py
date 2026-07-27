from __future__ import annotations

import threading
from pathlib import Path
from types import TracebackType

from .spool import DurableSpool, SpoolError, SpoolRecord


class LeaseRenewalError(SpoolError):
    """Raised when the background lease-renewal service cannot maintain ownership."""


class LeaseRenewer:
    """Maintain one active claim with a dedicated SQLite connection and heartbeat thread.

    The worker owns at most one spool record at a time. A claim-specific fencing token
    prevents a stale worker from completing a record after another worker has reclaimed it.
    This service refreshes the active claim's timestamp until the worker explicitly clears
    the claim before its final fenced database mutation.
    """

    def __init__(self, db_path: str | Path, *, interval_seconds: float) -> None:
        if interval_seconds <= 0:
            raise ValueError("lease renewal interval must be positive")
        self.db_path = Path(db_path)
        self.interval_seconds = interval_seconds
        self._stop = threading.Event()
        self._wake = threading.Event()
        self._started = threading.Event()
        self._condition = threading.Condition()
        self._record: SpoolRecord | None = None
        self._renewing_token: str | None = None
        self._failure: Exception | None = None
        self._thread = threading.Thread(
            target=self._run,
            name="lease-renewer",
            daemon=True,
        )

    def start(self) -> None:
        self._thread.start()
        if not self._started.wait(timeout=10.0):
            raise LeaseRenewalError("lease-renewal thread did not start")
        self.raise_if_failed()

    def track(self, record: SpoolRecord) -> None:
        self.raise_if_failed()
        with self._condition:
            if self._record is not None:
                raise LeaseRenewalError("a lease is already being renewed")
            self._record = record
            self._wake.set()

    def clear(self, record: SpoolRecord) -> None:
        """Stop renewing a claim and wait for any in-flight renewal to finish."""
        with self._condition:
            if self._record is not None:
                if self._record.lease_token != record.lease_token:
                    raise LeaseRenewalError("attempted to clear a different active lease")
                self._record = None
                self._wake.set()
            while self._renewing_token == record.lease_token:
                self._condition.wait(timeout=max(1.0, self.interval_seconds * 2.0))
        self.raise_if_failed()

    def raise_if_failed(self) -> None:
        with self._condition:
            failure = self._failure
        if failure is not None:
            raise LeaseRenewalError("lease-renewal service failed") from failure

    def close(self, *, raise_failure: bool = True) -> None:
        self._stop.set()
        self._wake.set()
        if self._thread.is_alive():
            self._thread.join(timeout=max(2.0, self.interval_seconds * 2.0))
        if self._thread.is_alive():
            raise LeaseRenewalError("lease-renewal thread did not stop")
        if raise_failure:
            self.raise_if_failed()

    def _run(self) -> None:
        try:
            with DurableSpool(self.db_path, synchronous="NORMAL") as spool:
                self._started.set()
                while not self._stop.is_set():
                    self._wake.wait(timeout=self.interval_seconds)
                    self._wake.clear()
                    if self._stop.is_set():
                        return

                    with self._condition:
                        record = self._record
                        if record is None:
                            continue
                        self._renewing_token = record.lease_token

                    try:
                        spool.renew_lease(record)
                    except Exception as error:
                        with self._condition:
                            current = self._record
                            if current is not None and current.lease_token == record.lease_token:
                                self._failure = error
                            self._renewing_token = None
                            self._condition.notify_all()
                        if self._failure is not None:
                            return
                        continue

                    with self._condition:
                        self._renewing_token = None
                        self._condition.notify_all()
        except Exception as error:
            with self._condition:
                self._failure = error
                self._renewing_token = None
                self._condition.notify_all()
            self._started.set()

    def __enter__(self) -> LeaseRenewer:
        self.start()
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        self.close(raise_failure=exc is None)
