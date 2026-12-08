"""SQLite WAL persistence, optimistic-lock baselines, retraction audits, and test harnesses."""

from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import random
import sqlite3
import tempfile
import threading
import time
import tracemalloc
from typing import Any, Callable, Sequence

from coldchain_drift_guard.probe_intake.contracts import ProbeReading, ReadingState

from .contracts import (
    BenchMetrics,
    EvidenceStatus,
    ExcursionEvidenceRecord,
    FuzzCaseReport,
    FuzzSuiteReport,
    LaneBaseline,
    LedgerError,
    LedgerErrorCode,
    PersistedReceivingDecision,
    PersistedVerdict,
    RetractionAuditEntry,
    VerdictStatus,
)


def default_data_dir() -> Path:
    """Return a writable data directory safe under read-only code mounts."""
    configured = os.environ.get("APP_DATA_DIR", "").strip()
    if configured:
        path = Path(configured)
    else:
        path = Path(tempfile.gettempdir()) / "coldchain_drift_guard_data"
    path.mkdir(parents=True, exist_ok=True)
    return path


class FleetLedgerService:
    """Thread-safe SQLite WAL repository for baselines, readings, retractions, and verdicts."""

    def __init__(self, data_dir: str | Path | None = None, db_name: str = "fleet_ledger.db") -> None:
        base_dir = Path(data_dir) if data_dir is not None else default_data_dir()
        base_dir.mkdir(parents=True, exist_ok=True)
        self._data_dir = base_dir
        self._db_path = base_dir / db_name
        self._lock = threading.RLock()
        self._journal_mode = "WAL"
        self._init_schema()

    @property
    def data_dir(self) -> Path:
        return self._data_dir

    @property
    def db_path(self) -> Path:
        return self._db_path

    @property
    def journal_mode(self) -> str:
        return self._journal_mode

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(str(self._db_path), timeout=15.0)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA foreign_keys=ON")
        conn.execute("PRAGMA synchronous=NORMAL")
        return conn

    def _init_schema(self) -> None:
        with self._lock:
            conn = self._connect()
            try:
                mode_row = conn.execute("PRAGMA journal_mode=WAL").fetchone()
                if mode_row is not None:
                    self._journal_mode = str(mode_row[0]).upper()
                conn.executescript(
                    """
                    CREATE TABLE IF NOT EXISTS lane_baselines (
                        lane_id TEXT NOT NULL,
                        version INTEGER NOT NULL,
                        revision INTEGER NOT NULL,
                        is_active INTEGER NOT NULL,
                        payload_json TEXT NOT NULL,
                        created_at_ms INTEGER NOT NULL,
                        PRIMARY KEY (lane_id, version)
                    );
                    CREATE INDEX IF NOT EXISTS idx_lane_baselines_active
                        ON lane_baselines(lane_id, is_active);

                    CREATE TABLE IF NOT EXISTS shipment_readings (
                        shipment_id TEXT NOT NULL,
                        reading_id TEXT NOT NULL,
                        lane_id TEXT NOT NULL,
                        probe_id TEXT NOT NULL,
                        event_ts_ms INTEGER NOT NULL,
                        ingest_ts_ms INTEGER NOT NULL,
                        raw_value REAL,
                        unit TEXT NOT NULL,
                        zone_profile TEXT NOT NULL,
                        state TEXT NOT NULL,
                        is_late INTEGER NOT NULL,
                        is_out_of_order INTEGER NOT NULL,
                        fault_code TEXT,
                        retracted INTEGER NOT NULL DEFAULT 0,
                        retract_reason TEXT,
                        PRIMARY KEY (shipment_id, reading_id)
                    );
                    CREATE INDEX IF NOT EXISTS idx_readings_shipment_ts
                        ON shipment_readings(shipment_id, event_ts_ms);

                    CREATE TABLE IF NOT EXISTS release_verdicts (
                        verdict_id TEXT PRIMARY KEY,
                        idempotency_key TEXT NOT NULL UNIQUE,
                        shipment_id TEXT NOT NULL,
                        lane_id TEXT NOT NULL,
                        baseline_version INTEGER NOT NULL,
                        baseline_revision INTEGER NOT NULL,
                        decision TEXT NOT NULL,
                        status TEXT NOT NULL,
                        supersedes_verdict_id TEXT,
                        payload_json TEXT NOT NULL,
                        created_at_ms INTEGER NOT NULL
                    );
                    CREATE INDEX IF NOT EXISTS idx_verdicts_shipment_status
                        ON release_verdicts(shipment_id, status, created_at_ms);

                    CREATE TABLE IF NOT EXISTS retraction_audit (
                        audit_id TEXT PRIMARY KEY,
                        shipment_id TEXT NOT NULL,
                        reading_id TEXT NOT NULL,
                        reason TEXT NOT NULL,
                        invalidated_verdict_ids_json TEXT NOT NULL,
                        retracted_at_ms INTEGER NOT NULL
                    );
                    CREATE INDEX IF NOT EXISTS idx_retraction_shipment
                        ON retraction_audit(shipment_id, retracted_at_ms);

                    CREATE TABLE IF NOT EXISTS excursion_evidence (
                        evidence_id TEXT PRIMARY KEY,
                        shipment_id TEXT NOT NULL,
                        lane_id TEXT NOT NULL,
                        interval_start_ms INTEGER NOT NULL,
                        interval_end_ms INTEGER NOT NULL,
                        duration_ms INTEGER NOT NULL,
                        severity TEXT NOT NULL,
                        peak_temp_c REAL,
                        trough_temp_c REAL,
                        source_reading_ids_json TEXT NOT NULL,
                        late_reading_ids_json TEXT NOT NULL,
                        confirmed_via TEXT NOT NULL,
                        first_confirmed_at_ms INTEGER NOT NULL,
                        last_reconfirmed_at_ms INTEGER NOT NULL,
                        status TEXT NOT NULL DEFAULT 'ACTIVE',
                        revoke_reason TEXT,
                        UNIQUE (shipment_id, interval_start_ms, interval_end_ms)
                    );
                    CREATE INDEX IF NOT EXISTS idx_evidence_shipment_status
                        ON excursion_evidence(shipment_id, status);

                    CREATE TABLE IF NOT EXISTS receiving_decisions (
                        receiving_decision_id TEXT PRIMARY KEY,
                        idempotency_key TEXT NOT NULL UNIQUE,
                        shipment_id TEXT NOT NULL,
                        lane_id TEXT NOT NULL,
                        seq INTEGER NOT NULL,
                        disposition TEXT NOT NULL,
                        session_state TEXT NOT NULL,
                        transition TEXT NOT NULL,
                        as_of_ms INTEGER NOT NULL,
                        opened_at_ms INTEGER NOT NULL,
                        deadline_ms INTEGER NOT NULL,
                        wait_remaining_ms INTEGER,
                        base_decision TEXT,
                        base_verdict_id TEXT,
                        drift_severity TEXT NOT NULL,
                        reasons_json TEXT NOT NULL,
                        assessment_json TEXT NOT NULL,
                        created_at_ms INTEGER NOT NULL,
                        UNIQUE (shipment_id, seq)
                    );
                    CREATE INDEX IF NOT EXISTS idx_receiving_shipment_seq
                        ON receiving_decisions(shipment_id, seq);
                    """
                )
                conn.commit()
            finally:
                conn.close()

    def _row_to_baseline(self, row: sqlite3.Row) -> LaneBaseline:
        data = json.loads(row["payload_json"])
        return LaneBaseline(
            lane_id=row["lane_id"],
            version=int(row["version"]),
            revision=int(row["revision"]),
            zone_profile=str(data["zone_profile"]),
            target_c=float(data["target_c"]),
            prior_mean_c=float(data["prior_mean_c"]),
            prior_var_c=float(data["prior_var_c"]),
            prior_strength_n0=float(data["prior_strength_n0"]),
            prior_alpha0=float(data["prior_alpha0"]),
            prior_beta0=float(data["prior_beta0"]),
            probe_bias_c=float(data.get("probe_bias_c", 0.0)),
            bin_edges=tuple(float(v) for v in data["bin_edges"]),
            bin_probs=tuple(float(v) for v in data["bin_probs"]),
            is_active=bool(row["is_active"]),
            created_at_ms=int(row["created_at_ms"]),
        )

    def publish_baseline(
        self,
        baseline: LaneBaseline,
        expected_revision: int | None = None,
    ) -> LaneBaseline:
        """Publish a new active lane baseline version with optimistic lock enforcement."""
        now_ms = baseline.created_at_ms or int(time.time() * 1000)
        with self._lock:
            conn = self._connect()
            try:
                cur_row = conn.execute(
                    """
                    SELECT MAX(version) AS max_ver, MAX(revision) AS max_rev
                    FROM lane_baselines
                    WHERE lane_id = ?
                    """,
                    (baseline.lane_id,),
                ).fetchone()
                max_ver = int(cur_row["max_ver"]) if cur_row["max_ver"] is not None else 0
                max_rev = int(cur_row["max_rev"]) if cur_row["max_rev"] is not None else 0

                if expected_revision is not None and expected_revision != max_rev:
                    raise LedgerError(
                        LedgerErrorCode.OPTIMISTIC_LOCK_CONFLICT,
                        (
                            f"Lane {baseline.lane_id} revision conflict: "
                            f"expected {expected_revision}, actual {max_rev}"
                        ),
                    )

                next_version = max_ver + 1 if baseline.version <= max_ver else baseline.version
                next_revision = max_rev + 1

                conn.execute(
                    "UPDATE lane_baselines SET is_active = 0 WHERE lane_id = ?",
                    (baseline.lane_id,),
                )

                payload = {
                    "zone_profile": baseline.zone_profile,
                    "target_c": baseline.target_c,
                    "prior_mean_c": baseline.prior_mean_c,
                    "prior_var_c": baseline.prior_var_c,
                    "prior_strength_n0": baseline.prior_strength_n0,
                    "prior_alpha0": baseline.prior_alpha0,
                    "prior_beta0": baseline.prior_beta0,
                    "probe_bias_c": baseline.probe_bias_c,
                    "bin_edges": list(baseline.bin_edges),
                    "bin_probs": list(baseline.bin_probs),
                }
                conn.execute(
                    """
                    INSERT INTO lane_baselines
                        (lane_id, version, revision, is_active, payload_json, created_at_ms)
                    VALUES (?, ?, ?, 1, ?, ?)
                    """,
                    (
                        baseline.lane_id,
                        next_version,
                        next_revision,
                        json.dumps(payload, sort_keys=True),
                        now_ms,
                    ),
                )
                # Invalidate active verdicts that were tied to older baseline versions.
                conn.execute(
                    """
                    UPDATE release_verdicts
                    SET status = ?
                    WHERE lane_id = ? AND status = ? AND baseline_version != ?
                    """,
                    (
                        VerdictStatus.INVALIDATED.value,
                        baseline.lane_id,
                        VerdictStatus.ACTIVE.value,
                        next_version,
                    ),
                )
                conn.commit()
                return LaneBaseline(
                    lane_id=baseline.lane_id,
                    version=next_version,
                    revision=next_revision,
                    zone_profile=baseline.zone_profile,
                    target_c=baseline.target_c,
                    prior_mean_c=baseline.prior_mean_c,
                    prior_var_c=baseline.prior_var_c,
                    prior_strength_n0=baseline.prior_strength_n0,
                    prior_alpha0=baseline.prior_alpha0,
                    prior_beta0=baseline.prior_beta0,
                    probe_bias_c=baseline.probe_bias_c,
                    bin_edges=baseline.bin_edges,
                    bin_probs=baseline.bin_probs,
                    is_active=True,
                    created_at_ms=now_ms,
                )
            finally:
                conn.close()

    def get_active_baseline(self, lane_id: str) -> LaneBaseline | None:
        with self._lock:
            conn = self._connect()
            try:
                row = conn.execute(
                    """
                    SELECT * FROM lane_baselines
                    WHERE lane_id = ? AND is_active = 1
                    ORDER BY revision DESC LIMIT 1
                    """,
                    (lane_id,),
                ).fetchone()
                return self._row_to_baseline(row) if row is not None else None
            finally:
                conn.close()

    def list_baselines(self, lane_id: str | None = None) -> list[LaneBaseline]:
        with self._lock:
            conn = self._connect()
            try:
                if lane_id is not None:
                    rows = conn.execute(
                        "SELECT * FROM lane_baselines WHERE lane_id = ? ORDER BY version ASC",
                        (lane_id,),
                    ).fetchall()
                else:
                    rows = conn.execute(
                        "SELECT * FROM lane_baselines ORDER BY lane_id ASC, version ASC"
                    ).fetchall()
                return [self._row_to_baseline(row) for row in rows]
            finally:
                conn.close()

    def rollback_baseline(
        self,
        lane_id: str,
        target_version: int,
        expected_revision: int | None = None,
    ) -> tuple[LaneBaseline, tuple[str, ...]]:
        """Reactivate a prior baseline version, bump revision, and invalidate stale verdicts."""
        with self._lock:
            conn = self._connect()
            try:
                cur_row = conn.execute(
                    "SELECT MAX(revision) AS max_rev FROM lane_baselines WHERE lane_id = ?",
                    (lane_id,),
                ).fetchone()
                max_rev = int(cur_row["max_rev"]) if cur_row["max_rev"] is not None else 0
                if max_rev == 0:
                    raise LedgerError(
                        LedgerErrorCode.BASELINE_NOT_FOUND,
                        f"No baselines exist for lane {lane_id}",
                    )
                if expected_revision is not None and expected_revision != max_rev:
                    raise LedgerError(
                        LedgerErrorCode.OPTIMISTIC_LOCK_CONFLICT,
                        f"Rollback conflict on {lane_id}: expected {expected_revision}, actual {max_rev}",
                    )

                target_row = conn.execute(
                    "SELECT * FROM lane_baselines WHERE lane_id = ? AND version = ?",
                    (lane_id, target_version),
                ).fetchone()
                if target_row is None:
                    raise LedgerError(
                        LedgerErrorCode.BASELINE_NOT_FOUND,
                        f"Target version {target_version} not found for lane {lane_id}",
                    )

                next_revision = max_rev + 1
                conn.execute(
                    "UPDATE lane_baselines SET is_active = 0 WHERE lane_id = ?",
                    (lane_id,),
                )
                conn.execute(
                    """
                    UPDATE lane_baselines
                    SET is_active = 1, revision = ?
                    WHERE lane_id = ? AND version = ?
                    """,
                    (next_revision, lane_id, target_version),
                )
                stale_rows = conn.execute(
                    """
                    SELECT verdict_id FROM release_verdicts
                    WHERE lane_id = ? AND status = ?
                    """,
                    (lane_id, VerdictStatus.ACTIVE.value),
                ).fetchall()
                stale_ids = tuple(str(r["verdict_id"]) for r in stale_rows)
                if stale_ids:
                    conn.execute(
                        """
                        UPDATE release_verdicts
                        SET status = ?
                        WHERE lane_id = ? AND status = ?
                        """,
                        (
                            VerdictStatus.INVALIDATED.value,
                            lane_id,
                            VerdictStatus.ACTIVE.value,
                        ),
                    )
                updated_row = conn.execute(
                    "SELECT * FROM lane_baselines WHERE lane_id = ? AND version = ?",
                    (lane_id, target_version),
                ).fetchone()
                conn.commit()
                return self._row_to_baseline(updated_row), stale_ids
            finally:
                conn.close()

    def save_readings(self, readings: Sequence[ProbeReading]) -> int:
        """Persist normalized probe readings idempotently using INSERT OR IGNORE."""
        if not readings:
            return 0
        with self._lock:
            conn = self._connect()
            try:
                inserted = 0
                for item in readings:
                    cur = conn.execute(
                        """
                        INSERT OR IGNORE INTO shipment_readings (
                            shipment_id, reading_id, lane_id, probe_id,
                            event_ts_ms, ingest_ts_ms, raw_value, unit,
                            zone_profile, state, is_late, is_out_of_order,
                            fault_code, retracted, retract_reason
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            item.shipment_id,
                            item.reading_id,
                            item.lane_id,
                            item.probe_id,
                            item.event_ts_ms,
                            item.ingest_ts_ms,
                            item.raw_value,
                            item.unit,
                            item.zone_profile,
                            item.state.value,
                            1 if item.is_late else 0,
                            1 if item.is_out_of_order else 0,
                            item.fault_code,
                            1 if item.retracted else 0,
                            item.retract_reason,
                        ),
                    )
                    inserted += cur.rowcount
                conn.commit()
                return inserted
            finally:
                conn.close()

    def list_readings(
        self,
        shipment_id: str,
        include_retracted: bool = False,
    ) -> list[ProbeReading]:
        with self._lock:
            conn = self._connect()
            try:
                if include_retracted:
                    rows = conn.execute(
                        """
                        SELECT * FROM shipment_readings
                        WHERE shipment_id = ?
                        ORDER BY event_ts_ms ASC, reading_id ASC
                        """,
                        (shipment_id,),
                    ).fetchall()
                else:
                    rows = conn.execute(
                        """
                        SELECT * FROM shipment_readings
                        WHERE shipment_id = ? AND retracted = 0
                        ORDER BY event_ts_ms ASC, reading_id ASC
                        """,
                        (shipment_id,),
                    ).fetchall()
                return [
                    ProbeReading(
                        reading_id=str(row["reading_id"]),
                        shipment_id=str(row["shipment_id"]),
                        lane_id=str(row["lane_id"]),
                        probe_id=str(row["probe_id"]),
                        event_ts_ms=int(row["event_ts_ms"]),
                        ingest_ts_ms=int(row["ingest_ts_ms"]),
                        raw_value=None if row["raw_value"] is None else float(row["raw_value"]),
                        unit=str(row["unit"]),
                        zone_profile=str(row["zone_profile"]),
                        state=ReadingState(str(row["state"])),
                        is_late=bool(row["is_late"]),
                        is_out_of_order=bool(row["is_out_of_order"]),
                        fault_code=row["fault_code"],
                        retracted=bool(row["retracted"]),
                        retract_reason=row["retract_reason"],
                    )
                    for row in rows
                ]
            finally:
                conn.close()

    def retract_reading(
        self,
        shipment_id: str,
        reading_id: str,
        reason: str,
        retracted_at_ms: int | None = None,
    ) -> RetractionAuditEntry:
        """Retract a persisted reading, invalidate active shipment verdicts, and write audit."""
        ts_ms = retracted_at_ms or int(time.time() * 1000)
        with self._lock:
            conn = self._connect()
            try:
                row = conn.execute(
                    """
                    SELECT reading_id FROM shipment_readings
                    WHERE shipment_id = ? AND reading_id = ?
                    """,
                    (shipment_id, reading_id),
                ).fetchone()
                if row is None:
                    raise LedgerError(
                        LedgerErrorCode.READING_NOT_FOUND,
                        f"Reading {reading_id} not found for shipment {shipment_id}",
                    )

                conn.execute(
                    """
                    UPDATE shipment_readings
                    SET retracted = 1, retract_reason = ?
                    WHERE shipment_id = ? AND reading_id = ?
                    """,
                    (reason, shipment_id, reading_id),
                )
                active_rows = conn.execute(
                    """
                    SELECT verdict_id FROM release_verdicts
                    WHERE shipment_id = ? AND status = ?
                    """,
                    (shipment_id, VerdictStatus.ACTIVE.value),
                ).fetchall()
                invalidated_ids = tuple(str(r["verdict_id"]) for r in active_rows)
                if invalidated_ids:
                    conn.execute(
                        """
                        UPDATE release_verdicts
                        SET status = ?
                        WHERE shipment_id = ? AND status = ?
                        """,
                        (
                            VerdictStatus.INVALIDATED.value,
                            shipment_id,
                            VerdictStatus.ACTIVE.value,
                        ),
                    )
                audit_digest = hashlib.sha256(
                    f"{shipment_id}:{reading_id}:{ts_ms}:{reason}".encode("utf-8")
                ).hexdigest()[:16]
                audit_id = f"ret-{audit_digest}"
                conn.execute(
                    """
                    INSERT OR REPLACE INTO retraction_audit (
                        audit_id, shipment_id, reading_id, reason,
                        invalidated_verdict_ids_json, retracted_at_ms
                    ) VALUES (?, ?, ?, ?, ?, ?)
                    """,
                    (
                        audit_id,
                        shipment_id,
                        reading_id,
                        reason,
                        json.dumps(list(invalidated_ids)),
                        ts_ms,
                    ),
                )
                conn.commit()
                return RetractionAuditEntry(
                    audit_id=audit_id,
                    shipment_id=shipment_id,
                    reading_id=reading_id,
                    reason=reason,
                    invalidated_verdict_ids=invalidated_ids,
                    retracted_at_ms=ts_ms,
                )
            finally:
                conn.close()

    def list_retraction_audits(self, shipment_id: str) -> list[RetractionAuditEntry]:
        with self._lock:
            conn = self._connect()
            try:
                rows = conn.execute(
                    """
                    SELECT * FROM retraction_audit
                    WHERE shipment_id = ?
                    ORDER BY retracted_at_ms ASC
                    """,
                    (shipment_id,),
                ).fetchall()
                return [
                    RetractionAuditEntry(
                        audit_id=str(row["audit_id"]),
                        shipment_id=str(row["shipment_id"]),
                        reading_id=str(row["reading_id"]),
                        reason=str(row["reason"]),
                        invalidated_verdict_ids=tuple(
                            json.loads(row["invalidated_verdict_ids_json"])
                        ),
                        retracted_at_ms=int(row["retracted_at_ms"]),
                    )
                    for row in rows
                ]
            finally:
                conn.close()

    def record_verdict(
        self,
        idempotency_key: str,
        shipment_id: str,
        lane_id: str,
        baseline_version: int,
        baseline_revision: int,
        decision: str,
        payload: dict[str, Any],
        supersedes_verdict_id: str | None = None,
        created_at_ms: int | None = None,
    ) -> tuple[PersistedVerdict, bool]:
        """Record a release verdict idempotently; returns (verdict, created_new)."""
        ts_ms = created_at_ms or int(time.time() * 1000)
        with self._lock:
            conn = self._connect()
            try:
                existing = conn.execute(
                    "SELECT * FROM release_verdicts WHERE idempotency_key = ?",
                    (idempotency_key,),
                ).fetchone()
                if existing is not None:
                    return self._row_to_verdict(existing), False

                prev_active = conn.execute(
                    """
                    SELECT verdict_id FROM release_verdicts
                    WHERE shipment_id = ? AND status = ?
                    ORDER BY created_at_ms DESC LIMIT 1
                    """,
                    (shipment_id, VerdictStatus.ACTIVE.value),
                ).fetchone()
                resolved_supersedes = supersedes_verdict_id
                if resolved_supersedes is None and prev_active is not None:
                    resolved_supersedes = str(prev_active["verdict_id"])

                conn.execute(
                    """
                    UPDATE release_verdicts
                    SET status = ?
                    WHERE shipment_id = ? AND status = ?
                    """,
                    (
                        VerdictStatus.INVALIDATED.value,
                        shipment_id,
                        VerdictStatus.ACTIVE.value,
                    ),
                )

                verdict_digest = hashlib.sha256(
                    f"{idempotency_key}:{shipment_id}:{ts_ms}".encode("utf-8")
                ).hexdigest()[:16]
                verdict_id = f"vrd-{verdict_digest}"

                conn.execute(
                    """
                    INSERT INTO release_verdicts (
                        verdict_id, idempotency_key, shipment_id, lane_id,
                        baseline_version, baseline_revision, decision, status,
                        supersedes_verdict_id, payload_json, created_at_ms
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        verdict_id,
                        idempotency_key,
                        shipment_id,
                        lane_id,
                        baseline_version,
                        baseline_revision,
                        decision,
                        VerdictStatus.ACTIVE.value,
                        resolved_supersedes,
                        json.dumps(payload, sort_keys=True),
                        ts_ms,
                    ),
                )
                conn.commit()
                row = conn.execute(
                    "SELECT * FROM release_verdicts WHERE verdict_id = ?",
                    (verdict_id,),
                ).fetchone()
                return self._row_to_verdict(row), True
            finally:
                conn.close()

    def get_active_verdict(self, shipment_id: str) -> PersistedVerdict | None:
        with self._lock:
            conn = self._connect()
            try:
                row = conn.execute(
                    """
                    SELECT * FROM release_verdicts
                    WHERE shipment_id = ? AND status = ?
                    ORDER BY created_at_ms DESC LIMIT 1
                    """,
                    (shipment_id, VerdictStatus.ACTIVE.value),
                ).fetchone()
                return self._row_to_verdict(row) if row is not None else None
            finally:
                conn.close()

    def list_verdicts(self, shipment_id: str) -> list[PersistedVerdict]:
        with self._lock:
            conn = self._connect()
            try:
                rows = conn.execute(
                    """
                    SELECT * FROM release_verdicts
                    WHERE shipment_id = ?
                    ORDER BY created_at_ms ASC
                    """,
                    (shipment_id,),
                ).fetchall()
                return [self._row_to_verdict(row) for row in rows]
            finally:
                conn.close()

    def _row_to_verdict(self, row: sqlite3.Row) -> PersistedVerdict:
        return PersistedVerdict(
            verdict_id=str(row["verdict_id"]),
            idempotency_key=str(row["idempotency_key"]),
            shipment_id=str(row["shipment_id"]),
            lane_id=str(row["lane_id"]),
            baseline_version=int(row["baseline_version"]),
            baseline_revision=int(row["baseline_revision"]),
            decision=str(row["decision"]),
            status=VerdictStatus(str(row["status"])),
            supersedes_verdict_id=row["supersedes_verdict_id"],
            payload=json.loads(row["payload_json"]),
            created_at_ms=int(row["created_at_ms"]),
        )

    # ------------------------------------------------------------------
    # Sticky excursion evidence ledger
    # ------------------------------------------------------------------

    def upsert_excursion_evidence(
        self,
        *,
        shipment_id: str,
        lane_id: str,
        interval_start_ms: int,
        interval_end_ms: int,
        severity: str,
        peak_temp_c: float | None,
        trough_temp_c: float | None,
        source_reading_ids: Sequence[str],
        late_reading_ids: Sequence[str],
        confirmed_via: str,
        confirmed_at_ms: int | None = None,
    ) -> tuple[ExcursionEvidenceRecord, bool]:
        """Register or reconfirm a sustained-excursion interval (idempotent by bounds)."""
        now_ms = confirmed_at_ms or int(time.time() * 1000)
        start_ms = int(interval_start_ms)
        end_ms = int(interval_end_ms)
        duration_ms = max(0, end_ms - start_ms)
        source_ids = tuple(source_reading_ids)
        late_ids = tuple(late_reading_ids)
        evidence_digest = hashlib.sha256(
            f"{shipment_id}:{start_ms}:{end_ms}".encode("utf-8")
        ).hexdigest()[:16]
        evidence_id = f"evd-{evidence_digest}"

        with self._lock:
            conn = self._connect()
            try:
                existing = conn.execute(
                    """
                    SELECT * FROM excursion_evidence
                    WHERE shipment_id = ? AND interval_start_ms = ? AND interval_end_ms = ?
                    """,
                    (shipment_id, start_ms, end_ms),
                ).fetchone()
                if existing is not None:
                    # Reconfirmation from a later recompute keeps the sticky basis alive
                    # (dense compliant supplements never delete it) and merges sources.
                    merged_sources = tuple(
                        dict.fromkeys(
                            list(json.loads(existing["source_reading_ids_json"]))
                            + list(source_ids)
                        )
                    )
                    merged_late = tuple(
                        dict.fromkeys(
                            list(json.loads(existing["late_reading_ids_json"]))
                            + list(late_ids)
                        )
                    )
                    old_severity = str(existing["severity"])
                    new_severity = (
                        "HARD"
                        if "HARD" in (old_severity, severity)
                        else "SOFT"
                    )
                    old_peak = existing["peak_temp_c"]
                    old_trough = existing["trough_temp_c"]
                    peak = peak_temp_c if old_peak is None else max(float(old_peak), float(peak_temp_c or old_peak))
                    trough = trough_temp_c if old_trough is None else min(float(old_trough), float(trough_temp_c or old_trough))
                    conn.execute(
                        """
                        UPDATE excursion_evidence
                        SET severity = ?, peak_temp_c = ?, trough_temp_c = ?,
                            source_reading_ids_json = ?, late_reading_ids_json = ?,
                            confirmed_via = ?, last_reconfirmed_at_ms = ?,
                            status = 'ACTIVE', revoke_reason = NULL
                        WHERE evidence_id = ?
                        """,
                        (
                            new_severity,
                            peak,
                            trough,
                            json.dumps(list(merged_sources), sort_keys=True),
                            json.dumps(list(merged_late), sort_keys=True),
                            confirmed_via,
                            now_ms,
                            evidence_id,
                        ),
                    )
                    conn.commit()
                    row = conn.execute(
                        "SELECT * FROM excursion_evidence WHERE evidence_id = ?",
                        (evidence_id,),
                    ).fetchone()
                    return self._row_to_evidence(row), False

                conn.execute(
                    """
                    INSERT INTO excursion_evidence (
                        evidence_id, shipment_id, lane_id, interval_start_ms,
                        interval_end_ms, duration_ms, severity, peak_temp_c,
                        trough_temp_c, source_reading_ids_json, late_reading_ids_json,
                        confirmed_via, first_confirmed_at_ms,
                        last_reconfirmed_at_ms, status, revoke_reason
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'ACTIVE', NULL)
                    """,
                    (
                        evidence_id,
                        shipment_id,
                        lane_id,
                        start_ms,
                        end_ms,
                        duration_ms,
                        severity,
                        peak_temp_c,
                        trough_temp_c,
                        json.dumps(list(source_ids), sort_keys=True),
                        json.dumps(list(late_ids), sort_keys=True),
                        confirmed_via,
                        now_ms,
                        now_ms,
                    ),
                )
                conn.commit()
                row = conn.execute(
                    "SELECT * FROM excursion_evidence WHERE evidence_id = ?",
                    (evidence_id,),
                ).fetchone()
                return self._row_to_evidence(row), True
            finally:
                conn.close()

    def _row_to_evidence(self, row: sqlite3.Row) -> ExcursionEvidenceRecord:
        return ExcursionEvidenceRecord(
            evidence_id=str(row["evidence_id"]),
            shipment_id=str(row["shipment_id"]),
            lane_id=str(row["lane_id"]),
            interval_start_ms=int(row["interval_start_ms"]),
            interval_end_ms=int(row["interval_end_ms"]),
            duration_ms=int(row["duration_ms"]),
            severity=str(row["severity"]),
            peak_temp_c=None if row["peak_temp_c"] is None else float(row["peak_temp_c"]),
            trough_temp_c=None if row["trough_temp_c"] is None else float(row["trough_temp_c"]),
            source_reading_ids=tuple(json.loads(row["source_reading_ids_json"])),
            late_reading_ids=tuple(json.loads(row["late_reading_ids_json"])),
            confirmed_via=str(row["confirmed_via"]),
            first_confirmed_at_ms=int(row["first_confirmed_at_ms"]),
            last_reconfirmed_at_ms=int(row["last_reconfirmed_at_ms"]),
            status=EvidenceStatus(str(row["status"])),
            revoke_reason=row["revoke_reason"],
        )

    def list_excursion_evidence(
        self,
        shipment_id: str,
        active_only: bool = False,
    ) -> list[ExcursionEvidenceRecord]:
        with self._lock:
            conn = self._connect()
            try:
                sql = "SELECT * FROM excursion_evidence WHERE shipment_id = ?"
                if active_only:
                    sql += " AND status = 'ACTIVE'"
                sql += " ORDER BY interval_start_ms ASC, evidence_id ASC"
                rows = conn.execute(sql, (shipment_id,)).fetchall()
                return [self._row_to_evidence(row) for row in rows]
            finally:
                conn.close()

    def revoke_excursion_evidence(
        self,
        evidence_id: str,
        reason: str,
        revoked_at_ms: int | None = None,
    ) -> ExcursionEvidenceRecord | None:
        ts_ms = revoked_at_ms or int(time.time() * 1000)
        with self._lock:
            conn = self._connect()
            try:
                row = conn.execute(
                    "SELECT * FROM excursion_evidence WHERE evidence_id = ?",
                    (evidence_id,),
                ).fetchone()
                if row is None:
                    return None
                conn.execute(
                    """
                    UPDATE excursion_evidence
                    SET status = 'REVOKED', revoke_reason = ?,
                        last_reconfirmed_at_ms = ?
                    WHERE evidence_id = ?
                    """,
                    (reason, ts_ms, evidence_id),
                )
                conn.commit()
                updated = conn.execute(
                    "SELECT * FROM excursion_evidence WHERE evidence_id = ?",
                    (evidence_id,),
                ).fetchone()
                return self._row_to_evidence(updated)
            finally:
                conn.close()

    # ------------------------------------------------------------------
    # Receiving gate decisions
    # ------------------------------------------------------------------

    def record_receiving_decision(
        self,
        *,
        idempotency_key: str,
        shipment_id: str,
        lane_id: str,
        disposition: str,
        session_state: str,
        transition: str,
        as_of_ms: int,
        opened_at_ms: int,
        deadline_ms: int,
        wait_remaining_ms: int | None,
        base_decision: str | None,
        base_verdict_id: str | None,
        drift_severity: str,
        reasons: Sequence[str],
        assessment: dict[str, Any],
        created_at_ms: int | None = None,
    ) -> tuple[PersistedReceivingDecision, bool]:
        """Persist a receiving adjudication with per-shipment monotonic sequence."""
        ts_ms = created_at_ms or int(time.time() * 1000)
        with self._lock:
            conn = self._connect()
            try:
                existing = conn.execute(
                    "SELECT * FROM receiving_decisions WHERE idempotency_key = ?",
                    (idempotency_key,),
                ).fetchone()
                if existing is not None:
                    return self._row_to_receiving(existing), False

                seq_row = conn.execute(
                    """
                    SELECT COALESCE(MAX(seq), 0) AS max_seq
                    FROM receiving_decisions WHERE shipment_id = ?
                    """,
                    (shipment_id,),
                ).fetchone()
                seq = int(seq_row["max_seq"]) + 1
                decision_digest = hashlib.sha256(
                    f"{idempotency_key}:{shipment_id}:{seq}".encode("utf-8")
                ).hexdigest()[:16]
                decision_id = f"rcv-{decision_digest}"
                conn.execute(
                    """
                    INSERT INTO receiving_decisions (
                        receiving_decision_id, idempotency_key, shipment_id, lane_id, seq,
                        disposition, session_state, transition, as_of_ms, opened_at_ms,
                        deadline_ms, wait_remaining_ms, base_decision, base_verdict_id,
                        drift_severity, reasons_json, assessment_json, created_at_ms
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        decision_id,
                        idempotency_key,
                        shipment_id,
                        lane_id,
                        seq,
                        disposition,
                        session_state,
                        transition,
                        int(as_of_ms),
                        int(opened_at_ms),
                        int(deadline_ms),
                        wait_remaining_ms,
                        base_decision,
                        base_verdict_id,
                        drift_severity,
                        json.dumps(list(reasons), ensure_ascii=False, sort_keys=True),
                        json.dumps(assessment, ensure_ascii=False, sort_keys=True),
                        ts_ms,
                    ),
                )
                conn.commit()
                row = conn.execute(
                    "SELECT * FROM receiving_decisions WHERE receiving_decision_id = ?",
                    (decision_id,),
                ).fetchone()
                return self._row_to_receiving(row), True
            finally:
                conn.close()

    def _row_to_receiving(self, row: sqlite3.Row) -> PersistedReceivingDecision:
        return PersistedReceivingDecision(
            receiving_decision_id=str(row["receiving_decision_id"]),
            idempotency_key=str(row["idempotency_key"]),
            shipment_id=str(row["shipment_id"]),
            lane_id=str(row["lane_id"]),
            seq=int(row["seq"]),
            disposition=str(row["disposition"]),
            session_state=str(row["session_state"]),
            transition=str(row["transition"]),
            as_of_ms=int(row["as_of_ms"]),
            opened_at_ms=int(row["opened_at_ms"]),
            deadline_ms=int(row["deadline_ms"]),
            wait_remaining_ms=(
                None if row["wait_remaining_ms"] is None else int(row["wait_remaining_ms"])
            ),
            base_decision=row["base_decision"],
            base_verdict_id=row["base_verdict_id"],
            drift_severity=str(row["drift_severity"]),
            reasons=tuple(json.loads(row["reasons_json"])),
            assessment=json.loads(row["assessment_json"]),
            created_at_ms=int(row["created_at_ms"]),
        )

    def list_receiving_decisions(self, shipment_id: str) -> list[PersistedReceivingDecision]:
        with self._lock:
            conn = self._connect()
            try:
                rows = conn.execute(
                    """
                    SELECT * FROM receiving_decisions
                    WHERE shipment_id = ? ORDER BY seq ASC
                    """,
                    (shipment_id,),
                ).fetchall()
                return [self._row_to_receiving(row) for row in rows]
            finally:
                conn.close()

    def latest_receiving_decision(self, shipment_id: str) -> PersistedReceivingDecision | None:
        decisions = self.list_receiving_decisions(shipment_id)
        return decisions[-1] if decisions else None

    def reconcile_ledger(self, manifest: dict[str, Any] | None = None) -> dict[str, Any]:
        """Cross-check every ledger table and (optionally) a replay manifest.

        Produces counts, per-shipment reconciliation rows, a deterministic ledger
        checksum, and a list of mismatches. ``ok`` is True only when every invariant
        and manifest expectation holds, so the replay ledger can be audited.
        """
        mismatches: list[str] = []
        with self._lock:
            conn = self._connect()
            try:
                integrity = conn.execute("PRAGMA integrity_check").fetchone()
                integrity_text = str(integrity[0]) if integrity is not None else "unknown"
                if integrity_text != "ok":
                    mismatches.append(f"SQLITE_INTEGRITY_CHECK_FAILED: {integrity_text}")

                fk_rows = conn.execute("PRAGMA foreign_key_check").fetchall()
                for fk in fk_rows:
                    mismatches.append(f"FOREIGN_KEY_VIOLATION: {tuple(fk)}")

                table_counts = {
                    table: int(
                        conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
                    )
                    for table in (
                        "lane_baselines",
                        "shipment_readings",
                        "release_verdicts",
                        "retraction_audit",
                        "excursion_evidence",
                        "receiving_decisions",
                    )
                }

                reading_rows = conn.execute(
                    "SELECT shipment_id, reading_id, state, retracted, event_ts_ms, "
                    "raw_value, unit FROM shipment_readings ORDER BY shipment_id, reading_id"
                ).fetchall()
                verdict_rows = conn.execute(
                    "SELECT verdict_id, idempotency_key, shipment_id, decision, status, "
                    "supersedes_verdict_id, baseline_version, baseline_revision "
                    "FROM release_verdicts ORDER BY verdict_id"
                ).fetchall()
                evidence_rows = conn.execute(
                    "SELECT evidence_id, shipment_id, status, interval_start_ms, "
                    "interval_end_ms, duration_ms, severity FROM excursion_evidence "
                    "ORDER BY evidence_id"
                ).fetchall()
                receiving_rows = conn.execute(
                    "SELECT receiving_decision_id, idempotency_key, shipment_id, seq, "
                    "disposition, session_state, transition, as_of_ms FROM receiving_decisions "
                    "ORDER BY receiving_decision_id"
                ).fetchall()
                audit_rows = conn.execute(
                    "SELECT audit_id, shipment_id, reading_id, reason, retracted_at_ms "
                    "FROM retraction_audit ORDER BY audit_id"
                ).fetchall()

                checksum_parts: list[str] = []
                checksum_parts.extend(
                    "R|" + "|".join("" if v is None else str(v) for v in row)
                    for row in reading_rows
                )
                checksum_parts.extend(
                    "V|" + "|".join("" if v is None else str(v) for v in row)
                    for row in verdict_rows
                )
                checksum_parts.extend(
                    "E|" + "|".join("" if v is None else str(v) for v in row)
                    for row in evidence_rows
                )
                checksum_parts.extend(
                    "D|" + "|".join("" if v is None else str(v) for v in row)
                    for row in receiving_rows
                )
                checksum_parts.extend(
                    "A|" + "|".join("" if v is None else str(v) for v in row)
                    for row in audit_rows
                )
                ledger_checksum = hashlib.sha256(
                    "\n".join(checksum_parts).encode("utf-8")
                ).hexdigest()

                # ---- Internal chain / sequence invariants ----
                verdict_ids = {str(r["verdict_id"]) for r in verdict_rows}
                for row in verdict_rows:
                    supersedes = row["supersedes_verdict_id"]
                    if supersedes is not None and str(supersedes) not in verdict_ids:
                        mismatches.append(
                            f"VERDICT_CHAIN_BROKEN: {row['verdict_id']} supersedes "
                            f"missing {supersedes}"
                        )

                evidence_source_ids: dict[str, set[str]] = {}
                for row in conn.execute(
                    "SELECT evidence_id, shipment_id, source_reading_ids_json FROM excursion_evidence"
                ).fetchall():
                    evidence_source_ids[str(row["evidence_id"])] = set(
                        json.loads(row["source_reading_ids_json"])
                    )
                reading_key = {
                    (str(r["shipment_id"]), str(r["reading_id"])) for r in reading_rows
                }
                for evidence_id, ids in evidence_source_ids.items():
                    shipment_id = str(
                        conn.execute(
                            "SELECT shipment_id FROM excursion_evidence WHERE evidence_id = ?",
                            (evidence_id,),
                        ).fetchone()["shipment_id"]
                    )
                    for rid in ids:
                        if (shipment_id, rid) not in reading_key:
                            mismatches.append(
                                f"EVIDENCE_SOURCE_MISSING: {evidence_id} -> {shipment_id}/{rid}"
                            )

                audit_reading_keys = {
                    (str(r["shipment_id"]), str(r["reading_id"])) for r in audit_rows
                }
                for key in audit_reading_keys:
                    if key not in reading_key:
                        mismatches.append(
                            f"RETRACTION_AUDIT_READING_MISSING: {key[0]}/{key[1]}"
                        )

                seq_by_shipment: dict[str, list[int]] = {}
                for row in receiving_rows:
                    seq_by_shipment.setdefault(str(row["shipment_id"]), []).append(
                        int(row["seq"])
                    )
                for shipment_id, seqs in seq_by_shipment.items():
                    if sorted(seqs) != list(range(1, len(seqs) + 1)):
                        mismatches.append(
                            f"RECEIVING_SEQ_GAP: {shipment_id} seq={sorted(seqs)}"
                        )

                active_verdict_by_shipment: dict[str, int] = {}
                for row in verdict_rows:
                    if str(row["status"]) == VerdictStatus.ACTIVE.value:
                        sid = str(row["shipment_id"])
                        active_verdict_by_shipment[sid] = (
                            active_verdict_by_shipment.get(sid, 0) + 1
                        )
                for sid, count in active_verdict_by_shipment.items():
                    if count > 1:
                        mismatches.append(
                            f"MULTIPLE_ACTIVE_VERDICTS: {sid} has {count} active verdicts"
                        )

                # ---- Per-shipment reconciliation rows ----
                readings_by_shipment: dict[str, list[sqlite3.Row]] = {}
                for row in reading_rows:
                    readings_by_shipment.setdefault(str(row["shipment_id"]), []).append(row)
                verdicts_by_shipment: dict[str, list[sqlite3.Row]] = {}
                for row in verdict_rows:
                    verdicts_by_shipment.setdefault(str(row["shipment_id"]), []).append(row)
                receiving_by_shipment: dict[str, list[sqlite3.Row]] = {}
                for row in receiving_rows:
                    receiving_by_shipment.setdefault(str(row["shipment_id"]), []).append(row)
                evidence_by_shipment: dict[str, int] = {}
                for row in evidence_rows:
                    sid = str(row["shipment_id"])
                    if str(row["status"]) == EvidenceStatus.ACTIVE.value:
                        evidence_by_shipment[sid] = evidence_by_shipment.get(sid, 0) + 1

                shipment_rows: list[dict[str, Any]] = []
                for sid in sorted(readings_by_shipment.keys() | verdicts_by_shipment.keys()):
                    s_readings = readings_by_shipment.get(sid, [])
                    s_verdicts = verdicts_by_shipment.get(sid, [])
                    s_receiving = receiving_by_shipment.get(sid, [])
                    retracted_count = sum(1 for r in s_readings if int(r["retracted"]) == 1)
                    shipment_rows.append(
                        {
                            "shipment_id": sid,
                            "reading_count": len(s_readings),
                            "active_reading_count": len(s_readings) - retracted_count,
                            "retracted_reading_count": retracted_count,
                            "verdict_count": len(s_verdicts),
                            "active_verdict_count": active_verdict_by_shipment.get(sid, 0),
                            "receiving_decision_count": len(s_receiving),
                            "active_evidence_count": evidence_by_shipment.get(sid, 0),
                            "latest_receiving_disposition": (
                                str(sorted(s_receiving, key=lambda r: int(r["seq"]))[-1]["disposition"])
                                if s_receiving
                                else None
                            ),
                        }
                    )

                manifest_report: dict[str, Any] | None = None
                if manifest is not None:
                    manifest_checksum = hashlib.sha256(
                        json.dumps(
                            manifest, ensure_ascii=False, sort_keys=True, separators=(",", ":")
                        ).encode("utf-8")
                    ).hexdigest()
                    expected_by_shipment: dict[str, dict[str, Any]] = {}
                    for case in manifest.get("cases", []):
                        sid = str(case["shipment_id"])
                        expected_ids: list[str] = []
                        retract_ids: list[str] = []
                        receive_checkpoints: list[dict[str, Any]] = []
                        for step in case.get("steps", []):
                            op = str(step.get("op", "ingest"))
                            if op == "ingest":
                                for item in step.get("readings", []):
                                    expected_ids.append(str(item["reading_id"]))
                            elif op == "retract":
                                retract_ids.append(str(step["reading_id"]))
                            elif op == "receive":
                                receive_checkpoints.append(step)
                        expected_by_shipment[sid] = {
                            "case_id": str(case.get("case_id", sid)),
                            "expected_reading_ids": expected_ids,
                            "expected_retracted_ids": retract_ids,
                            "receive_checkpoint_count": len(receive_checkpoints),
                            "receive_checkpoints": receive_checkpoints,
                        }

                    for sid, exp in expected_by_shipment.items():
                        ledger_ids = {
                            str(r["reading_id"]) for r in readings_by_shipment.get(sid, [])
                        }
                        expected_set = set(exp["expected_reading_ids"])
                        missing_in_ledger = sorted(expected_set - ledger_ids)
                        extra_in_ledger = sorted(ledger_ids - expected_set)
                        if missing_in_ledger:
                            mismatches.append(
                                f"MANIFEST_READINGS_MISSING: {sid} -> {missing_in_ledger[:10]}"
                            )
                        if extra_in_ledger:
                            mismatches.append(
                                f"MANIFEST_READINGS_EXTRA: {sid} -> {extra_in_ledger[:10]}"
                            )
                        for rid in exp["expected_retracted_ids"]:
                            match = next(
                                (
                                    r
                                    for r in readings_by_shipment.get(sid, [])
                                    if str(r["reading_id"]) == rid
                                ),
                                None,
                            )
                            if match is None:
                                mismatches.append(
                                    f"MANIFEST_RETRACT_READING_MISSING: {sid}/{rid}"
                                )
                            elif int(match["retracted"]) != 1:
                                mismatches.append(
                                    f"MANIFEST_RETRACT_NOT_APPLIED: {sid}/{rid}"
                                )
                        ledger_receiving = receiving_by_shipment.get(sid, [])
                        if len(ledger_receiving) < exp["receive_checkpoint_count"]:
                            mismatches.append(
                                f"MANIFEST_RECEIVE_CHECKPOINTS_MISSING: {sid} "
                                f"expected>={exp['receive_checkpoint_count']}, "
                                f"ledger={len(ledger_receiving)}"
                            )
                        for cp in exp["receive_checkpoints"]:
                            want_disposition = cp.get("expect", {}).get("disposition")
                            cp_as_of_raw = cp.get("as_of_ms", cp.get("as_of"))
                            try:
                                if isinstance(cp_as_of_raw, str):
                                    from coldchain_drift_guard.probe_intake.service import (
                                        normalize_utc_ms,
                                    )

                                    cp_as_of = normalize_utc_ms(cp_as_of_raw)
                                elif cp_as_of_raw is not None:
                                    cp_as_of = int(cp_as_of_raw)
                                else:
                                    cp_as_of = None
                            except Exception:  # noqa: BLE001 - manifest validation detail
                                cp_as_of = None
                            if want_disposition is not None and cp_as_of is not None:
                                hit = any(
                                    int(r["as_of_ms"]) == int(cp_as_of)
                                    and str(r["disposition"]) == str(want_disposition)
                                    for r in ledger_receiving
                                )
                                if not hit:
                                    mismatches.append(
                                        f"MANIFEST_CHECKPOINT_DISPOSITION_MISMATCH: {sid} "
                                        f"as_of={cp_as_of} want={want_disposition}"
                                    )

                    manifest_report = {
                        "manifest_id": manifest.get("manifest_id"),
                        "manifest_checksum": manifest_checksum,
                        "case_count": len(manifest.get("cases", [])),
                        "expected_shipments": sorted(expected_by_shipment.keys()),
                    }

                return {
                    "ok": not mismatches,
                    "integrity_check": integrity_text,
                    "foreign_key_violations": [tuple(fk) for fk in fk_rows],
                    "table_counts": table_counts,
                    "ledger_checksum": ledger_checksum,
                    "manifest": manifest_report,
                    "shipments": shipment_rows,
                    "mismatches": mismatches,
                }
            finally:
                conn.close()


class BenchmarkHarness:
    """Measures throughput, P50/P95 batch latency, and tracemalloc peak memory."""

    def run(
        self,
        total_items: int,
        batch_size: int,
        batch_fn: Callable[[int, int], Any],
    ) -> BenchMetrics:
        if total_items <= 0 or batch_size <= 0:
            raise LedgerError(
                LedgerErrorCode.INVALID_BASELINE,
                "total_items and batch_size must be positive",
            )
        was_tracing = tracemalloc.is_tracing()
        if not was_tracing:
            tracemalloc.start()
        tracemalloc.reset_peak()

        latencies_ms: list[float] = []
        t0 = time.perf_counter()
        processed = 0
        batch_idx = 0
        while processed < total_items:
            count = min(batch_size, total_items - processed)
            b0 = time.perf_counter()
            batch_fn(batch_idx, count)
            b1 = time.perf_counter()
            latencies_ms.append((b1 - b0) * 1000.0)
            processed += count
            batch_idx += 1
        t1 = time.perf_counter()
        current_bytes, peak_bytes = tracemalloc.get_traced_memory()
        if not was_tracing:
            tracemalloc.stop()

        elapsed_ms = max((t1 - t0) * 1000.0, 1e-6)
        throughput = float(total_items) / (elapsed_ms / 1000.0)
        sorted_lat = sorted(latencies_ms)
        p50 = sorted_lat[int(0.50 * (len(sorted_lat) - 1))]
        p95 = sorted_lat[int(0.95 * (len(sorted_lat) - 1))]

        return BenchMetrics(
            items=total_items,
            batches=len(latencies_ms),
            elapsed_ms=elapsed_ms,
            throughput_per_sec=throughput,
            p50_batch_ms=p50,
            p95_batch_ms=p95,
            peak_memory_bytes=peak_bytes,
            current_memory_bytes=current_bytes,
        )


class InvariantFuzzHarness:
    """Runs deterministic seeded invariant checks across cold-chain scenarios."""

    def run_suite(
        self,
        seed: int,
        rounds: int,
        unit_check: Callable[[random.Random], tuple[bool, int, list[str]]],
        permutation_check: Callable[[random.Random], tuple[bool, int, list[str]]],
        retraction_check: Callable[[random.Random], tuple[bool, int, list[str]]],
        extreme_check: Callable[[random.Random], tuple[bool, int, list[str]]],
    ) -> FuzzSuiteReport:
        rng = random.Random(seed)
        checks = (
            ("unit_invariance", unit_check),
            ("permutation_invariance", permutation_check),
            ("late_retraction", retraction_check),
            ("extreme_temperature", extreme_check),
        )
        reports: list[FuzzCaseReport] = []
        for name, fn in checks:
            passed = 0
            failed = 0
            quarantined = 0
            codes: set[str] = set()
            for _ in range(max(1, rounds)):
                ok, q_count, err_codes = fn(rng)
                if ok:
                    passed += 1
                else:
                    failed += 1
                quarantined += q_count
                codes.update(err_codes)
            reports.append(
                FuzzCaseReport(
                    name=name,
                    rounds=max(1, rounds),
                    passed=passed,
                    failed=failed,
                    quarantined_anomalies=quarantined,
                    error_codes=tuple(sorted(codes)),
                )
            )

        return FuzzSuiteReport(
            seed=seed,
            total_rounds=sum(r.rounds for r in reports),
            all_passed=all(r.failed == 0 for r in reports),
            cases=tuple(reports),
        )
