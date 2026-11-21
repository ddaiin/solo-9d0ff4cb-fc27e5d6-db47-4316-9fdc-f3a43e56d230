"""Extra edge cases: runtime cap, concurrent submissions, artifacts listing."""

from __future__ import annotations

import concurrent.futures
import io
import time
import zipfile

from conftest import SAMPLE_FILES, submit, wait_for_state


def test_runtime_cap_fails_undecided_job(client):
    job = wait_for_state(
        client,
        submit(
            client,
            SAMPLE_FILES,
            first_delay_seconds=30,
            retry_delay_seconds=30,
            first_wait_seconds=0.2,
            max_runtime_seconds=1.5,
        )["job_id"],
        timeout=20,
    )
    assert job["state"] == "failed"
    assert "runtime limit" in job["detail"]
    assert all(a["state"] == "failed" for a in job["attempts"])
    assert client.get(f"/jobs/{job['job_id']}/artifact").status_code == 404


def test_first_round_failure_near_cap_never_starts_a_late_retry(client):
    """Regression: a failed round 1 must not retry after the total cap.

    Round 1 fails immediately; the retry would take 30 s, but the absolute
    cap fires at 1 s -- before the retry executor can finish.  The job must
    fail on the timeout, no round-2 artifact may appear, and no round-2
    attempt may remain running.
    """
    job_id = submit(
        client,
        SAMPLE_FILES,
        first_fail="true",
        retry_delay_seconds=30,
        first_wait_seconds=0.2,
        max_runtime_seconds=1.0,
    )["job_id"]
    job = wait_for_state(client, job_id, timeout=20)
    assert job["state"] == "failed"
    assert "runtime limit" in job["detail"]
    rounds = {a["round"]: a["state"] for a in job["attempts"]}
    assert rounds[1] == "failed"
    # A late retry must never be left running, and must never publish.
    if 2 in rounds:
        assert rounds[2] == "failed"
    assert job["artifact"] is None
    assert client.get(f"/jobs/{job_id}/artifact").status_code == 404
    # Give any wrongly-spawned executor a moment and confirm the job stays failed.
    time.sleep(0.5)
    again = client.get(f"/jobs/{job_id}").json()
    assert again["state"] == "failed"
    assert again["artifact"] is None
    assert all(a["state"] != "running" for a in again["attempts"])


def test_cap_while_waiting_for_retry_settles_even_without_running_attempt(client):
    """Regression for the gap: round 1 failed, cap fires before retry insert.

    The retry row is created lazily; the runtime cap can land while no attempt
    row is "running".  The timer used to skip enforcement in that window,
    leaving the job running forever and letting a late retry publish.  Now the
    cap must settle the job regardless.  Round 1 fails fast (its simulated
    failure is immediate) so the deadline at 1 s catches the waiting retry.
    """
    job_id = submit(
        client,
        SAMPLE_FILES,
        first_fail="true",
        retry_delay_seconds=30,
        first_wait_seconds=0.05,
        max_runtime_seconds=1.0,
    )["job_id"]
    job = wait_for_state(client, job_id, timeout=20)
    assert job["state"] == "failed"
    assert "runtime limit" in job["detail"]
    assert all(a["state"] == "failed" for a in job["attempts"])
    assert client.get(f"/jobs/{job_id}/artifact").status_code == 404


def test_cap_terminates_running_executor_and_reaps_it(client):
    """An executor still sleeping when the cap fires must be killed, not leaked."""
    import subprocess

    # Match the interpreter module form, not this test's own command line.
    pattern = "[a]pp.executor"
    job_id = submit(
        client,
        SAMPLE_FILES,
        first_delay_seconds=30,
        retry_delay_seconds=30,
        first_wait_seconds=0.1,
        max_runtime_seconds=1.0,
    )["job_id"]
    job = wait_for_state(client, job_id, timeout=20)
    assert job["state"] == "failed"
    # Allow the deadline handler's terminate/reap cycle to complete.
    deadline = time.monotonic() + 5
    leaked = ""
    while time.monotonic() < deadline:
        result = subprocess.run(
            ["pgrep", "-f", pattern], capture_output=True, text=True
        )
        if result.returncode != 0:
            break
        leaked = result.stdout
        time.sleep(0.1)
    else:  # pragma: no cover - failure path
        raise AssertionError(f"executor process leaked: {leaked}")


def test_published_before_cap_keeps_artifact_and_winner(client):
    """A ZIP published within the cap stays downloadable after the cap fires."""
    job = wait_for_state(
        client,
        submit(
            client,
            SAMPLE_FILES,
            first_delay_seconds=0.1,
            retry_delay_seconds=30,
            first_wait_seconds=0.05,
            max_runtime_seconds=1.0,
        )["job_id"],
        timeout=20,
    )
    assert job["state"] == "succeeded"
    sha = job["artifact"]["sha256"]
    # Wait past the absolute cap; the straggler retry is stood down but the
    # published ZIP and winner record must remain available.
    time.sleep(1.2)
    current = client.get(f"/jobs/{job['job_id']}").json()
    assert current["state"] == "succeeded"
    assert current["artifact"]["sha256"] == sha
    response = client.get(f"/jobs/{job['job_id']}/artifact")
    assert response.status_code == 200
    assert zipfile.ZipFile(io.BytesIO(response.content)).testzip() is None
    winner = client.get(f"/jobs/{job['job_id']}/winner").json()
    assert winner["sha256"] == sha
    assert all(a["state"] != "running" for a in current["attempts"])


def test_concurrent_jobs_publish_independently(client):
    def one(index: int) -> dict:
        job = wait_for_state(
            client,
            submit(
                client,
                [("f.txt", f"job-{index}\n".encode())],
                first_delay_seconds=0.05 * index,
            )["job_id"],
        )
        return job

    with concurrent.futures.ThreadPoolExecutor(max_workers=5) as pool:
        jobs = list(pool.map(one, range(5)))

    assert {j["state"] for j in jobs} == {"succeeded"}
    shas = {j["artifact"]["sha256"] for j in jobs}
    assert len(shas) == 5

    listing = client.get("/jobs", params={"limit": 100}).json()
    assert listing["total"] >= 5
    winners = client.get("/winners").json()
    assert len(winners) >= 5
    for winner in winners:
        assert client.get(winner["download_url"]).status_code == 200


def test_zip_contains_submitted_content(client):
    files = [("data/values.csv", b"a,b\n1,2\n"), ("notes.txt", b"hello\n")]
    job = wait_for_state(client, submit(client, files)["job_id"])
    response = client.get(f"/jobs/{job['job_id']}/artifact")
    archive = zipfile.ZipFile(io.BytesIO(response.content))
    for name, data in files:
        assert archive.read(name) == data
    assert job["artifact"]["file_count"] == len(files)


def test_options_roundtrip(client):
    job = wait_for_state(
        client,
        submit(
            client,
            SAMPLE_FILES,
            first_delay_seconds="0.1",
            retry_delay_seconds="0.2",
            first_wait_seconds="3",
        )["job_id"],
    )
    options = job["options"]
    assert options["first_delay_seconds"] == 0.1
    assert options["retry_delay_seconds"] == 0.2
    assert options["first_wait_seconds"] == 3


def test_invalid_options_rejected(client):
    response = client.post(
        "/jobs",
        files=[("files", ("a.txt", b"x", "text/plain"))],
        data={"max_runtime_seconds": "1", "first_wait_seconds": "10"},
    )
    assert response.status_code == 422
