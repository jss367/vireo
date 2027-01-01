"""Shared launch prologue for background-job routes.

For routes decorated with ``background_job``, the helper captures the runner,
catalog key and database path on the request thread, then hands the
route a :class:`JobLaunch`. Worker closures can use ``ctx.thread_db()`` to
open a catalog-bound connection; ``ctx.start(...)`` calls ``runner.start``
and returns ``{"job_id": ...}``. Routes choose which operations to call::

    @app.route("/api/jobs/thumbnails", methods=["POST"])
    @background_job
    def api_job_thumbnails(ctx):
        def work(job):
            thread_db = ctx.thread_db()
            ...
        return ctx.start("thumbnails", work)

``@background_job`` must sit *inside* ``@app.route`` (closest to the
function) so Flask registers the wrapped view. Routes keep full control of
request validation: returning any Flask response before calling
``ctx.start`` short-circuits without starting a job.
"""

from __future__ import annotations

import functools
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from typing import TYPE_CHECKING, Any, Concatenate, Protocol

from flask import Response, g, has_request_context, jsonify
from job_runner.work_control import JobCancelled as JobCancelled

if TYPE_CHECKING:
    from db import Database
    from jobs import JobRunner
    from services.service_types import JobDict, JobWork, JsonDict
    from web.web_types import GetDb, GetRunner


class JobLaunch:
    """Per-request context for launching one background job.

    ``runner`` is the app's :class:`jobs.JobRunner`; ``workspace_id`` is the
    workspace that was active when the request arrived. Both are captured on
    the request thread so worker closures never touch Flask's ``g``.
    """

    __slots__ = ("runner", "workspace_id", "db_path", "_db_factory")

    def __init__(
        self, runner: JobRunner, workspace_id: int | None, db_path: str,
        db_factory: Callable[[str], Database],
    ) -> None:
        self.runner = runner
        self.workspace_id = workspace_id
        self.db_path = db_path
        self._db_factory = db_factory

    def thread_db(self) -> Database:
        """Open a worker-thread database bound to the request's workspace.

        Call this *inside* the work closure: SQLite connections are not
        shared across threads, and the request connection in ``g`` is closed
        when the request ends.
        """
        db = self._db_factory(self.db_path)
        if self.workspace_id is not None:
            db.verify_catalog_key(self.workspace_id)
        return db

    @contextmanager
    def download_progress(self, job: JobDict) -> Iterator[None]:
        """Report one file at a time, including its size when known."""
        from hub_download import report_download_bytes

        def progress(filename: str, current: int, total: int) -> None:
            self.runner.push_event(job["id"], "progress", {
                "current": current, "total": total, "unit": "bytes",
                "current_file": filename, "phase": "Downloading " + filename, "rate": 0,
            })

        with report_download_bytes(progress):
            yield

    def check_cancelled(self, job: JobDict) -> None:
        """Exit on cancellation without parking while holding a shared resource."""
        if self.runner.cancellation_requested(job["id"]):
            raise JobCancelled("Job cancelled")

    def checkpoint(self, job: JobDict) -> None:
        """Pause or exit between completed units of work.

        Call only after releasing transactions, shared locks, and active
        subprocesses. The runner records the cancellation when this unwinds.
        """
        if self.runner.is_cancelled(job["id"]):
            raise JobCancelled("Job cancelled")

    def start_job(
        self, job_type: str, work: JobWork, config: JsonDict | None = None,
        # Forwarded to JobRunner.start, whose keywords are untyped.
        **kwargs: Any,
    ) -> str:
        """Register ``work`` with the runner and return the new job id.

        ``workspace_id`` defaults to the request's catalog key; any
        other keyword is forwarded to :meth:`jobs.JobRunner.start` unchanged
        (``pausable``, ``runtime_warning``, ``ephemeral``, ...).
        """
        kwargs.setdefault("workspace_id", self.workspace_id)
        if has_request_context() and g.get("library_review"):
            config = {**(config or {}), "review_required": True}
        if has_request_context() and g.get("recovery_lineage"):
            kwargs.setdefault("lineage", g.recovery_lineage)
        return self.runner.start(job_type, work, config=config, **kwargs)

    def start(
        self, job_type: str, work: JobWork, config: JsonDict | None = None, *,
        extra: JsonDict | None = None,
        # Forwarded to JobRunner.start, whose keywords are untyped.
        **kwargs: Any,
    ) -> Response:
        """Start the job and return the standard ``{"job_id": ...}`` response.

        ``extra`` adds keys alongside ``job_id`` for routes whose clients
        expect more than the id (for example a ``total`` for progress UIs).
        """
        job_id = self.start_job(job_type, work, config=config, **kwargs)
        payload: JsonDict = {"job_id": job_id}
        if extra:
            payload.update(extra)
        return jsonify(payload)


class BackgroundJob(Protocol):
    """The ``@background_job`` decorator: binds a :class:`JobLaunch` first."""

    def __call__[**P, R](self, view: Callable[Concatenate[JobLaunch, P], R], /) -> Callable[P, R]: ...


def make_background_job(
    get_runner: GetRunner, get_db: GetDb, db_path: str, db_factory: Callable[[str], Database],
) -> BackgroundJob:
    """Build the ``@background_job`` decorator for one application.

    ``get_runner`` and ``get_db`` are called per request (the runner is
    looked up lazily so tests may swap ``app._job_runner``). ``db_factory``
    is the class used for worker-thread connections, normally ``Database``.
    """

    def background_job[**P, R](view: Callable[Concatenate[JobLaunch, P], R], /) -> Callable[P, R]:
        @functools.wraps(view)
        def wrapper(*args: P.args, **kwargs: P.kwargs) -> R:
            ctx = JobLaunch(
                get_runner(),
                get_db().catalog_key,
                db_path,
                db_factory,
            )
            return view(ctx, *args, **kwargs)

        return wrapper

    return background_job
