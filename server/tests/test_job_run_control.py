"""Cancelling, deleting and regenerating a job must respect ownership and never
leave two pipeline runs on the same job."""

import asyncio
import uuid
from unittest.mock import patch

from app.main import app
from app.services import job_runner
from fastapi.testclient import TestClient

from tests.test_data_isolation import _upload, _user


class _FakeRun:
    """Stands in for an active asyncio task of process_job."""

    def __init__(self) -> None:
        self.cancelled = False

    def done(self) -> bool:
        return self.cancelled

    def cancel(self) -> None:
        self.cancelled = True


def _start_fake_run(job_id: str) -> _FakeRun:
    run = _FakeRun()
    job_runner.ACTIVE_JOB_TASKS[job_id] = run  # type: ignore[assignment]
    return run


def _clear(job_id: str) -> None:
    job_runner.ACTIVE_JOB_TASKS.pop(job_id, None)
    job_runner.CANCELLED_JOB_IDS.discard(job_id)


def test_other_users_cannot_stop_a_running_job():
    with patch("app.api.v1.uploads.enqueue_process_job", return_value="mocked"):
        with TestClient(app) as client:
            alice, _ = _user(client)
            bob, _ = _user(client)
            job = _upload(client, alice)
            run = _start_fake_run(job)
            try:
                assert client.delete(f"/api/v1/jobs/{job}", headers=bob).status_code == 404
                assert client.post(f"/api/v1/jobs/{job}/cancel", headers=bob).status_code == 404
                assert not run.cancelled
                assert job not in job_runner.CANCELLED_JOB_IDS
                assert client.get(f"/api/v1/jobs/{job}", headers=alice).status_code == 200

                # the owner still can
                assert client.delete(f"/api/v1/jobs/{job}", headers=alice).status_code == 204
                assert run.cancelled
            finally:
                _clear(job)


def test_cancel_without_a_running_pipeline_leaves_no_flag_behind():
    with patch("app.api.v1.uploads.enqueue_process_job", return_value="mocked"):
        with TestClient(app) as client:
            alice, _ = _user(client)
            job = _upload(client, alice)
            try:
                client.post(f"/api/v1/jobs/{job}/cancel", headers=alice)
                # a leftover flag would make the job's next run exit at once
                assert job not in job_runner.CANCELLED_JOB_IDS
            finally:
                _clear(job)


def test_regenerate_is_refused_while_the_job_is_running():
    with patch("app.api.v1.uploads.enqueue_process_job", return_value="mocked"):
        with TestClient(app) as client:
            alice, _ = _user(client)
            job = _upload(client, alice)
            run = _start_fake_run(job)
            try:
                with patch("app.api.v1.jobs.enqueue_process_job") as enqueue:
                    r = client.post(f"/api/v1/jobs/{job}/regenerate", headers=alice)
                assert r.status_code == 409, r.text
                assert r.json()["detail"]["code"] == "job_running"
                enqueue.assert_not_called()
                assert job_runner.ACTIVE_JOB_TASKS.get(job) is run
            finally:
                _clear(job)


def test_a_finished_run_does_not_clear_a_newer_runs_record():
    with TestClient(app):  # creates the database tables
        job_id = str(uuid.uuid4())  # no such job: the run returns early
        newer = _FakeRun()

        async def go() -> None:
            task = asyncio.create_task(job_runner.process_job(job_id))
            await asyncio.sleep(0)  # the run registers itself, then waits on the DB
            job_runner.ACTIVE_JOB_TASKS[job_id] = newer  # type: ignore[assignment]
            await task

        try:
            asyncio.run(go())
            assert job_runner.ACTIVE_JOB_TASKS.get(job_id) is newer
        finally:
            _clear(job_id)
