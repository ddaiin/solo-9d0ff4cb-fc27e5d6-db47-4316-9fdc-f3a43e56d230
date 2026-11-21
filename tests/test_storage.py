"""Storage-level unit tests for terminal-state rules."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

from app.models import JobOptions
from app.storage import RUNTIME_LIMIT_ERROR, Storage
from app.utils import iso, utcnow


def _storage(tmp_path, max_runtime: float = 5.0) -> Storage:
    storage = Storage(tmp_path / "db.sqlite3")
    storage.create_job(
        "job",
        JobOptions(first_wait_seconds=0.1, max_runtime_seconds=max_runtime),
        datetime.now(timezone.utc),
    )
    return storage


def _backdate(storage: Storage, job_id: str = "job", seconds: float = 1.0) -> None:
    """Force a job's persisted deadline into the past."""
    with storage._lock:
        storage._conn.execute(
            "UPDATE jobs SET deadline_at = ? WHERE job_id = ?",
            (iso(utcnow() - timedelta(seconds=seconds)), job_id),
        )


def test_stop_running_fails_undecided_job(tmp_path):
    storage = _storage(tmp_path)
    storage.stop_running("job", "runtime limit")
    view = storage.get_job("job")
    assert view is not None
    assert view.state.value == "failed"
    assert view.attempts[0].state.value == "failed"
    # A late executor result for the stopped attempt is ignored.
    assert storage.finish_attempt("job", 1, zip_sha256="h", zip_name="z.zip") == "ignored"
    assert storage.get_artifact("job") is None
    storage.close()


def test_stop_running_keeps_published_artifact(tmp_path):
    storage = _storage(tmp_path)
    assert storage.finish_attempt("job", 1, zip_sha256="h", zip_name="z.zip") == "published"
    storage.stop_running("job", "runtime limit")
    view = storage.get_job("job")
    assert view is not None
    assert view.state.value == "succeeded"
    assert view.attempts[0].state.value == "succeeded"
    storage.close()


def test_retry_row_is_created_at_most_once(tmp_path):
    storage = _storage(tmp_path)
    assert storage.begin_attempt("job", 2) is True
    assert storage.begin_attempt("job", 2) is False
    assert len(storage.get_job("job").attempts) == 2
    storage.close()


def test_no_retry_after_publication(tmp_path):
    storage = _storage(tmp_path)
    assert storage.finish_attempt("job", 1, zip_sha256="h", zip_name="z.zip") == "published"
    assert storage.begin_attempt("job", 2) is False
    storage.close()


def test_job_fails_only_after_both_rounds(tmp_path):
    storage = _storage(tmp_path)
    assert storage.finish_attempt("job", 1, error="boom") == "failed"
    assert storage.get_job("job").state.value == "running"
    assert storage.begin_attempt("job", 2) is True
    assert storage.finish_attempt("job", 2, error="boom") == "failed"
    view = storage.get_job("job")
    assert view.state.value == "failed"
    assert "round 1: boom" in (view.detail or "")
    storage.close()


def test_mark_interrupted_is_idempotent(tmp_path):
    storage = _storage(tmp_path)
    assert storage.mark_interrupted() == 1
    assert storage.mark_interrupted() == 0
    assert storage.get_job("job").state.value == "interrupted"
    storage.close()


def test_finish_attempt_rejects_zip_after_deadline(tmp_path):
    """The durable gate: a ZIP landing after the cap can never publish."""
    storage = _storage(tmp_path)
    storage.begin_attempt("job", 2)
    # Backdate the persisted deadline to the past, simulating a cap that fired
    # before this result was committed.
    _backdate(storage)
    outcome = storage.finish_attempt(
        "job", 2, zip_sha256="late", zip_name="artifact-round2.zip"
    )
    assert outcome == "expired"
    view = storage.get_job("job")
    assert view.state.value == "failed"
    assert view.detail == RUNTIME_LIMIT_ERROR
    assert storage.get_artifact("job") is None
    assert all(a.state.value == "failed" for a in view.attempts)
    # A still-later result cannot resurrect the expired job either.
    assert storage.finish_attempt("job", 1, error="late") == "ignored"
    storage.close()


def test_begin_attempt_blocked_after_deadline(tmp_path):
    """A retry must never be inserted once the absolute cap has passed."""
    storage = _storage(tmp_path)
    _backdate(storage)
    assert storage.begin_attempt("job", 2) is False
    view = storage.get_job("job")
    assert view.state.value == "failed"
    assert len(view.attempts) == 1  # no retry row created
    storage.close()


def test_expire_overdue_jobs_is_idempotent_and_scoped(tmp_path):
    storage = _storage(tmp_path)
    # A second, still-valid job must be untouched by expiry.
    storage.create_job(
        "fresh",
        JobOptions(first_wait_seconds=0.1, max_runtime_seconds=60),
        datetime.now(timezone.utc),
    )
    _backdate(storage)
    expired = storage.expire_overdue_jobs()
    assert expired == ["job"]
    assert storage.expire_overdue_jobs() == []
    assert storage.get_job("job").state.value == "failed"
    assert storage.get_job("fresh").state.value == "running"
    storage.close()


def test_published_job_is_not_expired_and_keeps_artifact(tmp_path):
    storage = _storage(tmp_path)
    assert (
        storage.finish_attempt("job", 1, zip_sha256="h", zip_name="z.zip")
        == "published"
    )
    _backdate(storage)
    assert storage.expire_overdue_jobs() == []
    view = storage.get_job("job")
    assert view.state.value == "succeeded"
    assert storage.get_artifact("job")["sha256"] == "h"
    storage.close()


def test_deadline_backfilled_for_legacy_rows(tmp_path):
    """Rows written without a deadline get one derived from options/created_at."""
    storage = _storage(tmp_path, max_runtime=3)
    with storage._lock:
        storage._conn.execute(
            "UPDATE jobs SET deadline_at = NULL WHERE job_id = ?", ("job",)
        )
    storage.close()
    reopened = Storage(tmp_path / "db.sqlite3")  # migration runs in __init__
    row = reopened._row("SELECT deadline_at FROM jobs WHERE job_id = ?", "job")
    assert row["deadline_at"] is not None
    reopened.close()
