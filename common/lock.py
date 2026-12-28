"""Lock on the final test set (docs/CONVENTIONS.md, Test sets).

A job that would train on, score or evaluate tokens created in FINAL["test"] stops unless it is given
--unlock-test, and even then only from TEST_UNLOCK (UTC date) on.
"""
import sys
from datetime import date, datetime, timezone

from common.config import FINAL, TEST_UNLOCK


def day_ts(day: str) -> int:
    return int(datetime.strptime(day, "%Y-%m-%d").replace(tzinfo=timezone.utc).timestamp())


def range_ts(rng: tuple[str, str]) -> tuple[int, int]:
    return day_ts(rng[0]), day_ts(rng[1])


def touches_final(rng: tuple[str, str]) -> bool:
    lo, hi = range_ts(rng)
    f_lo, f_hi = range_ts(FINAL["test"])
    return lo < f_hi and hi > f_lo


def require_unlock(rng: tuple[str, str], unlock: bool, what: str, today: date | None = None) -> None:
    if not touches_final(rng):
        return
    today = today or datetime.now(timezone.utc).date()
    if not unlock:
        sys.exit(f"{what} touches the final test set {FINAL['test'][0]} - {FINAL['test'][1]}, which is scored once, "
                 f"on {TEST_UNLOCK}: pass --unlock-test on that day.")
    if today < datetime.strptime(TEST_UNLOCK, "%Y-%m-%d").date():
        sys.exit(f"The final test set is locked until {TEST_UNLOCK} (today is {today}).")
