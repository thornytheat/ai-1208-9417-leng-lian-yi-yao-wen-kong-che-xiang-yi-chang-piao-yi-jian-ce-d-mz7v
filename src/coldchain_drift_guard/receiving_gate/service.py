"""Receiving gate: coverage accounting, sticky excursion basis, and sign-off state machine."""

from __future__ import annotations

import hashlib
import statistics
from dataclasses import replace
from typing import Sequence

from coldchain_drift_guard.fleet_ledger.contracts import ExcursionEvidenceRecord
from coldchain_drift_guard.probe_intake.contracts import ProbeReading, ReadingState
from coldchain_drift_guard.unit_harmonizer.contracts import HarmonizedReading

from .contracts import (
    RECEIVING_POLICY_VERSION,
    CoverageGap,
    CoverageReport,
    ExcursionInterval,
    ReceivingAssessment,
    ReceivingDisposition,
    ReceivingPolicyConfig,
    ReceivingReasonCode as Codes,
    ReceivingSessionState,
)


def build_receiving_idempotency_key(
    *,
    shipment_id: str,
    lane_id: str,
    as_of_ms: int,
    opened_at_ms: int,
    deadline_ms: int,
    active_reading_ids: Sequence[str],
    sticky_evidence_ids: Sequence[str],
    base_verdict_id: str | None,
    policy: ReceivingPolicyConfig,
) -> str:
    """Deterministic key binding a receiving decision to its complete evidence state."""
    canonical_ids = ",".join(sorted(active_reading_ids))
    canonical_evidence = ",".join(sorted(sticky_evidence_ids))
    raw = (
        f"{RECEIVING_POLICY_VERSION}|{shipment_id}|{lane_id}|asof{as_of_ms}"
        f"|open{opened_at_ms}|deadline{deadline_ms}"
        f"|base={base_verdict_id or 'none'}|ev={canonical_evidence}"
        f"|cadence={policy.expected_cadence_ms}|cov={policy.min_coverage_ratio}"
        f"|long={policy.long_excursion_min_duration_ms}|wait={policy.receiving_wait_max_ms}"
        f"|ids={canonical_ids}"
    )
    digest = hashlib.sha256(raw.encode("utf-8")).hexdigest()[:24]
    return f"recv-{digest}"


def infer_cadence_ms(timestamps: Sequence[int], fallback_ms: int, min_diffs: int = 3) -> int:
    """Infer contracted sampling cadence as the median positive inter-sample delta."""
    ordered = sorted(int(t) for t in timestamps)
    diffs = [b - a for a, b in zip(ordered, ordered[1:]) if b > a]
    if len(diffs) >= min_diffs:
        median = int(round(statistics.median(diffs)))
        if median > 0:
            return median
    return int(fallback_ms)


def _merge_spans(spans: Sequence[tuple[int, int]]) -> list[tuple[int, int]]:
    if not spans:
        return []
    ordered = sorted(spans)
    merged: list[list[int]] = [list(ordered[0])]
    for start, end in ordered[1:]:
        current = merged[-1]
        if start <= current[1]:
            if end > current[1]:
                current[1] = end
        else:
            merged.append([start, end])
    return [(start, end) for start, end in merged]


class ReceivingGateService:
    """Pure evidence accounting and disposition rules for the unloading gate."""

    def __init__(self, config: ReceivingPolicyConfig | None = None) -> None:
        self._config = config or ReceivingPolicyConfig()

    @property
    def config(self) -> ReceivingPolicyConfig:
        return self._config

    def with_overrides(
        self,
        *,
        expected_cadence_ms: int | None = None,
        min_coverage_ratio: float | None = None,
        long_excursion_min_duration_ms: int | None = None,
        receiving_wait_max_ms: int | None = None,
        gap_factor: float | None = None,
    ) -> "ReceivingGateService":
        """Return a gate with per-request policy overrides."""
        kwargs: dict[str, object] = {}
        if expected_cadence_ms is not None:
            kwargs["expected_cadence_ms"] = int(expected_cadence_ms)
        if min_coverage_ratio is not None:
            kwargs["min_coverage_ratio"] = float(min_coverage_ratio)
        if long_excursion_min_duration_ms is not None:
            kwargs["long_excursion_min_duration_ms"] = int(
                long_excursion_min_duration_ms
            )
        if receiving_wait_max_ms is not None:
            kwargs["receiving_wait_max_ms"] = int(receiving_wait_max_ms)
        if gap_factor is not None:
            kwargs["gap_factor"] = float(gap_factor)
        if not kwargs:
            return self
        return ReceivingGateService(replace(self._config, **kwargs))

    def build_coverage(
        self,
        active_readings: Sequence[ProbeReading],
        window_start_ms: int,
        window_end_ms: int,
        cadence_ms: int | None = None,
    ) -> CoverageReport:
        """Union coverage of the receiving window by usable measurements.

        Every usable sample covers a half-cadence span on each side; the complement
        of the merged spans is the explicit set of *missing-evidence intervals*.
        Explicit MISSING/PROBE_FAULT markers are counted but never cover time.
        """
        config = self._config
        window_start = int(window_start_ms)
        window_end = max(int(window_end_ms), window_start)
        window_ms = max(1, window_end - window_start)

        usable_ts = [
            int(r.event_ts_ms)
            for r in active_readings
            if r.is_usable_measurement()
        ]
        missing_markers = sum(1 for r in active_readings if r.state == ReadingState.MISSING)
        fault_markers = sum(
            1 for r in active_readings if r.state == ReadingState.PROBE_FAULT
        )

        cadence = int(cadence_ms) if cadence_ms else infer_cadence_ms(
            usable_ts,
            fallback_ms=config.expected_cadence_ms,
            min_diffs=config.cadence_infer_min_diffs,
        )
        half = cadence / 2.0

        spans: list[tuple[int, int]] = []
        id_by_ts: dict[int, list[str]] = {}
        for reading in active_readings:
            if not reading.is_usable_measurement():
                continue
            ts = int(reading.event_ts_ms)
            id_by_ts.setdefault(ts, []).append(reading.reading_id)
            start = max(window_start, int(round(ts - half)))
            end = min(window_end, int(round(ts + half)))
            if end > start:
                spans.append((start, end))

        merged = _merge_spans(spans)
        covered_ms = sum(end - start for start, end in merged)
        covered_ms = min(covered_ms, window_ms)
        ratio = covered_ms / float(window_ms) if window_ms > 0 else 1.0

        # Complement segments of the window are uncovered evidence intervals.
        gaps: list[CoverageGap] = []
        cursor = window_start
        for seg_start, seg_end in merged:
            if seg_start > cursor:
                gaps.append(
                    self._make_gap(
                        start=cursor,
                        end=seg_start,
                        cadence_ms=cadence,
                        id_by_ts=id_by_ts,
                        side="left",
                    )
                )
            cursor = max(cursor, seg_end)
        if cursor < window_end:
            gaps.append(
                self._make_gap(
                    start=cursor,
                    end=window_end,
                    cadence_ms=cadence,
                    id_by_ts=id_by_ts,
                    side="right",
                )
            )

        return CoverageReport(
            window_start_ms=window_start,
            window_end_ms=window_end,
            window_ms=window_end - window_start,
            cadence_ms=cadence,
            usable_point_count=len(usable_ts),
            missing_marker_count=missing_markers,
            fault_marker_count=fault_markers,
            covered_ms=covered_ms,
            coverage_ratio=min(1.0, max(0.0, ratio)),
            gaps=tuple(gaps),
        )

    def _make_gap(
        self,
        *,
        start: int,
        end: int,
        cadence_ms: int,
        id_by_ts: dict[int, list[str]],
        side: str,
    ) -> CoverageGap:
        duration = max(0, end - start)
        # A complement segment wider than one extra cadence step means at least one
        # expected sample interval was entirely unobserved.
        material = duration > cadence_ms * (self._config.gap_factor - 1.0)
        prev_id = None
        next_id = None
        if side == "left":
            prev_candidates = [ts for ts in id_by_ts if ts <= start]
            if prev_candidates:
                prev_ts = max(prev_candidates)
                prev_id = id_by_ts[prev_ts][0]
            next_candidates = [ts for ts in id_by_ts if ts >= end]
            if next_candidates:
                next_ts = min(next_candidates)
                next_id = id_by_ts[next_ts][0]
        else:
            prev_candidates = [ts for ts in id_by_ts if ts <= start]
            if prev_candidates:
                prev_ts = max(prev_candidates)
                prev_id = id_by_ts[prev_ts][0]
        detail = (
            f"uncovered_evidence_interval={duration}ms "
            f"cadence={cadence_ms}ms material={material}"
        )
        return CoverageGap(
            start_ms=start,
            end_ms=end,
            duration_ms=duration,
            prev_reading_id=prev_id,
            next_reading_id=next_id,
            material=material,
            detail=detail,
        )

    def detect_excursion_intervals(
        self,
        harmonized_readings: Sequence[HarmonizedReading],
        late_reading_ids: Sequence[str] | set[str] = (),
        cadence_ms: int | None = None,
    ) -> tuple[ExcursionInterval, ...]:
        """Group consecutive out-of-band samples into sustained intervals."""
        ordered = sorted(
            harmonized_readings, key=lambda r: (r.event_ts_ms, r.reading_id)
        )
        if not ordered:
            return ()
        late_set = set(late_reading_ids)
        # Group against the contracted cadence (or an explicit override) so that a
        # long excursion is not fragmented by a later dense compliant backfill whose
        # median spacing would otherwise shrink the bridge.
        cadence = int(cadence_ms) if cadence_ms else int(
            self._config.expected_cadence_ms
        )
        bridge = max(cadence, int(cadence * self._config.gap_factor))

        oob = [r for r in ordered if r.is_soft_excursion or r.is_hard_excursion]
        intervals: list[ExcursionInterval] = []
        run: list[HarmonizedReading] = []

        def _flush(chunk: list[HarmonizedReading]) -> None:
            if not chunk:
                return
            start_ms = chunk[0].event_ts_ms
            end_ms = chunk[-1].event_ts_ms
            duration = end_ms - start_ms
            ids = tuple(r.reading_id for r in chunk)
            late_ids = tuple(r.reading_id for r in chunk if r.reading_id in late_set)
            severity = "HARD" if any(r.is_hard_excursion for r in chunk) else "SOFT"
            interval_id = hashlib.sha256(
                f"{chunk[0].shipment_id}|{start_ms}|{end_ms}".encode("utf-8")
            ).hexdigest()[:16]
            intervals.append(
                ExcursionInterval(
                    interval_id=f"int-{interval_id}",
                    start_ms=start_ms,
                    end_ms=end_ms,
                    duration_ms=duration,
                    severity=severity,
                    peak_temp_c=max(r.celsius_calibrated for r in chunk),
                    trough_temp_c=min(r.celsius_calibrated for r in chunk),
                    reading_ids=ids,
                    late_reading_ids=late_ids,
                    confirmed_via="LATE_RECORD" if late_ids else "LIVE",
                    qualifies_sticky=(
                        duration >= self._config.long_excursion_min_duration_ms
                        or severity == "HARD" and duration >= cadence
                    ),
                )
            )

        for item in oob:
            if not run:
                run = [item]
                continue
            gap = item.event_ts_ms - run[-1].event_ts_ms
            if gap <= bridge:
                run.append(item)
            else:
                _flush(run)
                run = [item]
        _flush(run)
        return tuple(intervals)

    def decide(
        self,
        *,
        shipment_id: str,
        lane_id: str,
        as_of_ms: int,
        opened_at_ms: int,
        deadline_ms: int,
        base_decision: str,
        base_reasons: Sequence[str],
        drift_severity: str,
        oscillation: dict[str, Any],
        coverage: CoverageReport,
        intervals: Sequence[ExcursionInterval],
        sticky_evidence: Sequence[ExcursionEvidenceRecord],
        active_reading_ids: Sequence[str],
        base_verdict_id: str | None,
        previous_disposition: str | None,
    ) -> ReceivingAssessment:
        """Apply safety precedence and the bounded wait / resume state machine."""
        policy = self._config
        as_of = int(as_of_ms)
        opened = int(opened_at_ms)
        deadline = int(deadline_ms)
        wait_remaining = max(0, deadline - as_of) if as_of < deadline else 0

        reasons: list[str] = []
        codes: list[str] = []
        disposition = ReceivingDisposition.SIGN_OFF
        state = ReceivingSessionState.SIGNED_OFF

        base_upper = (base_decision or "").upper()
        sticky_active = tuple(e for e in sticky_evidence if e.status.value == "ACTIVE")
        oscillation_on = bool(oscillation.get("oscillation_detected"))
        gap_unresolved = (
            coverage.material_gap_count > 0
            or coverage.coverage_ratio < policy.min_coverage_ratio
        )

        # 1. Hard trip recall always wins; no waiting for supplements.
        if base_upper == ReceivingDisposition.RECALL_INSPECT.value:
            disposition = ReceivingDisposition.RECALL_INSPECT
            state = ReceivingSessionState.RECALLED
            codes.append(Codes.BASE_RECALL.value)
            reasons.extend(f"TRIP_RECALL: {r}" for r in base_reasons)

        # 2. Sticky long-excursion evidence: dense compliant supplements cannot
        #    dilute the confirmed observation basis. Holds until evidence is revoked
        #    through retraction reconciliation or explicit quality clearance.
        if disposition != ReceivingDisposition.RECALL_INSPECT and sticky_active:
            disposition = ReceivingDisposition.HOLD_OBSERVATION
            state = ReceivingSessionState.HELD
            codes.append(Codes.STICKY_LONG_EXCURSION.value)
            for ev in sticky_active:
                reasons.append(
                    f"STICKY_LONG_EXCURSION_EVIDENCE: {ev.evidence_id} "
                    f"interval={ev.interval_start_ms}..{ev.interval_end_ms} "
                    f"duration_ms={ev.duration_ms} severity={ev.severity} "
                    f"via={ev.confirmed_via} sources={len(ev.source_reading_ids)}"
                )

        # 3. Existing trip quarantine verdict (drift alert/warning, calibrated risk,
        #    dropout ratio, stale baseline, ...) carries into receiving.
        if (
            disposition != ReceivingDisposition.RECALL_INSPECT
            and base_upper == "QUARANTINE_HOLD"
        ):
            disposition = ReceivingDisposition.HOLD_OBSERVATION
            state = ReceivingSessionState.HELD
            codes.append(Codes.BASE_HOLD.value)
            reasons.extend(f"TRIP_QUARANTINE: {r}" for r in base_reasons)

        # 4. Compressor cycling / edge-hugging oscillation is a receiving warning
        #    basis even when sparse-lane smoothing released the aggregate verdict.
        if (
            disposition != ReceivingDisposition.RECALL_INSPECT
            and oscillation_on
            and Codes.OSCILLATION_WARNING.value not in codes
        ):
            codes.append(Codes.OSCILLATION_WARNING.value)
            reasons.append(
                "COMPRESSOR_CYCLING_OSCILLATION_WARNING: "
                f"reversals={oscillation.get('oscillation_reversals')}, "
                f"cycles={oscillation.get('oscillation_cycles')}, "
                f"bound_hugs={oscillation.get('bound_hug_count')}, "
                f"amplitude_c={oscillation.get('oscillation_amplitude_c')}"
            )
            if disposition == ReceivingDisposition.SIGN_OFF:
                disposition = ReceivingDisposition.HOLD_OBSERVATION
                state = ReceivingSessionState.HELD

        # 5. Missing-evidence intervals: bounded wait for supplements, then hold.
        if disposition == ReceivingDisposition.SIGN_OFF and gap_unresolved:
            gap_desc = "; ".join(
                f"[{g.start_ms},{g.end_ms}] {g.duration_ms}ms"
                for g in coverage.gaps
                if g.material or g.duration_ms > 0
            )
            if as_of < deadline:
                disposition = ReceivingDisposition.WAITING_SUPPLEMENT
                state = ReceivingSessionState.OPEN
                codes.append(Codes.EVIDENCE_GAP_WAIT.value)
                reasons.append(
                    f"EVIDENCE_GAP_WAITING_SUPPLEMENT: coverage={coverage.coverage_ratio:.3f}, "
                    f"material_gaps={coverage.material_gap_count} wait_remaining_ms={wait_remaining} "
                    f"gaps={gap_desc}"
                )
            else:
                disposition = ReceivingDisposition.HOLD_OBSERVATION
                state = ReceivingSessionState.HELD
                codes.append(Codes.EVIDENCE_GAP_TIMEOUT.value)
                if coverage.coverage_ratio < policy.min_coverage_ratio:
                    codes.append(Codes.COVERAGE_LOW.value)
                reasons.append(
                    f"EVIDENCE_GAP_UNRESOLVED_AT_DEADLINE: coverage="
                    f"{coverage.coverage_ratio:.3f}<{policy.min_coverage_ratio:.2f}, "
                    f"material_gaps={coverage.material_gap_count} gaps={gap_desc}; "
                    "retracted adjacent misreads do not restore missing evidence"
                )

        # 6. Clean receipt -> sign off (or resume after a prior hold/wait).
        if disposition == ReceivingDisposition.SIGN_OFF:
            codes.append(Codes.INITIAL_SIGN_OFF.value)
            if base_reasons:
                reasons.extend(str(r) for r in base_reasons)
            if previous_disposition in (
                ReceivingDisposition.HOLD_OBSERVATION.value,
                ReceivingDisposition.WAITING_SUPPLEMENT.value,
                "QUARANTINE_HOLD",
            ):
                codes.append(Codes.RESUME_SIGN_OFF.value)
                reasons.append(
                    "RESUME_SIGN_OFF_AFTER_EVIDENCE_RESTORED: all coverage and "
                    "safety gates now pass"
                )

        transition = self._transition(previous_disposition, disposition)

        idem_key = build_receiving_idempotency_key(
            shipment_id=shipment_id,
            lane_id=lane_id,
            as_of_ms=as_of,
            opened_at_ms=opened,
            deadline_ms=deadline,
            active_reading_ids=active_reading_ids,
            sticky_evidence_ids=[e.evidence_id for e in sticky_active],
            base_verdict_id=base_verdict_id,
            policy=policy,
        )

        return ReceivingAssessment(
            shipment_id=shipment_id,
            lane_id=lane_id,
            disposition=disposition,
            session_state=state,
            transition=transition,
            as_of_ms=as_of,
            opened_at_ms=opened,
            deadline_ms=deadline,
            wait_remaining_ms=(wait_remaining if disposition == ReceivingDisposition.WAITING_SUPPLEMENT else None),
            reasons=tuple(reasons) if reasons else ("RECEIVING_SIGN_OFF",),
            reason_codes=tuple(codes),
            coverage=coverage,
            intervals=tuple(intervals),
            sticky_evidence_ids=tuple(e.evidence_id for e in sticky_active),
            base_decision=base_upper,
            base_verdict_id=base_verdict_id,
            drift_severity=str(drift_severity),
            oscillation={
                "oscillation_detected": bool(oscillation.get("oscillation_detected")),
                "oscillation_reversals": int(oscillation.get("oscillation_reversals", 0)),
                "oscillation_cycles": int(oscillation.get("oscillation_cycles", 0)),
                "bound_hug_count": int(oscillation.get("bound_hug_count", 0)),
                "oscillation_amplitude_c": float(
                    oscillation.get("oscillation_amplitude_c", 0.0)
                ),
            },
            idempotency_key=idem_key,
        )

    @staticmethod
    def _transition(previous: str | None, current: ReceivingDisposition) -> str:
        cur = current.value
        if previous is None:
            return f"INITIAL_{cur}"
        if previous == cur:
            return f"CONTINUE_{cur}"
        if cur == ReceivingDisposition.SIGN_OFF.value:
            return "RESUME_SIGN_OFF"
        if cur == ReceivingDisposition.HOLD_OBSERVATION.value and previous in (
            ReceivingDisposition.WAITING_SUPPLEMENT.value,
        ):
            return "DEADLINE_TIMEOUT_HOLD"
        if cur == ReceivingDisposition.RECALL_INSPECT.value:
            return "ESCALATE_RECALL"
        if cur == ReceivingDisposition.WAITING_SUPPLEMENT.value:
            return "OPEN_WAIT_SUPPLEMENT"
        return f"TRANSITION_{previous}_TO_{cur}"
