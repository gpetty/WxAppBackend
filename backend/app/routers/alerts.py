"""
User-facing alerts for the blend API (`alerts` in /forecast and /status).

Each alert is {code, severity, source, message}.  `code` is stable and meant for
front-end logic; `message` is plain English that can be shown to users as is.
An empty list means no known problem.
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Optional

import pandas as pd

# Same limits as scripts/wxmonitor.py (tests/test_alerts.py keeps them in step).
MAX_AGE_H: dict[str, float] = {"nbm": 6.0, "ndfd": 6.0, "gfs": 18.0}
MIN_TIME_STEPS: dict[str, int] = {"nbm": 90, "ndfd": 50}

_SUBJECT = {
    "nbm":  "long-range forecast",
    "ndfd": "7-day forecast",
    "gfs":  "pressure and density altitude forecast",
}
_SEVERITY_ORDER = {"error": 0, "warning": 1, "info": 2}


def _alert(source: str, problem: str) -> dict[str, str]:
    subject = _SUBJECT[source]
    if problem == "unavailable":
        severity = "error"
        message  = f"The {subject} is temporarily unavailable. Some information may be missing."
    elif problem == "incomplete":
        severity = "warning"
        message  = (f"The latest {subject} update is incomplete. "
                    f"Some hours may be missing or estimated.")
    else:
        severity = "warning"
        message  = (f"The {subject} has not been updated in over {MAX_AGE_H[source]:.0f} hours. "
                    f"Conditions may have changed.")
    if source == "gfs":
        severity = "info"
    return {"code": f"{source}_{problem}", "severity": severity,
            "source": source, "message": message}


def source_alerts(
    source:    str,
    store,
    available: bool,
    cycle_tag: Optional[str] = None,
    check_age: bool = True,
) -> list[dict[str, str]]:
    """
    Alerts for one source ("nbm" | "ndfd" | "gfs").

    available : False if the store is not loaded or could not be queried.
    cycle_tag : the cycle being served; None means the current one.
    check_age : False for drift requests, where old data is what was asked for.
    """
    if not available:
        return [_alert(source, "unavailable")]

    tag = cycle_tag or store.current_cycle_tag
    out = []

    if source in MIN_TIME_STEPS:
        run = next((r for r in store.available_runs if r["cycle_tag"] == tag), None)
        if run is not None and run["n_fxx"] < MIN_TIME_STEPS[source]:
            out.append(_alert(source, "incomplete"))

    if check_age:
        cycle = pd.Timestamp(store.current_cycle_time)
        cycle = cycle.tz_localize("UTC") if cycle.tzinfo is None else cycle.tz_convert("UTC")
        age_h = (datetime.now(timezone.utc) - cycle).total_seconds() / 3600
        if age_h > MAX_AGE_H[source]:
            out.append(_alert(source, "stale"))

    return out


def most_severe_first(alerts: list[dict[str, str]]) -> list[dict[str, str]]:
    return sorted(alerts, key=lambda a: _SEVERITY_ORDER[a["severity"]])
