"""Command-line entry point: run the service or single-cycle operations."""

from __future__ import annotations

import argparse
import fcntl
import json
import logging
import signal
import sys
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from threading import Event
from time import monotonic

import httpx

from .config import ConfigError, load_app_config, settings_from_env
from .db import Database
from .fetch_transport import PublicFetchTransport
from .feeds import RequestPacer
from .llm import OpenAICompatibleClient
from .pipeline import CycleSummary, Pipeline
from .publisher import write_atomic
from .server import STATUS_FILENAME, FeedServer

log = logging.getLogger("signalfeed")


class ServiceAlreadyRunning(Exception):
    pass


@contextmanager
def _instance_lock(data_dir):
    data_dir.mkdir(parents=True, exist_ok=True)
    with (data_dir / "signalfeed.lock").open("a") as handle:
        try:
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise ServiceAlreadyRunning("SignalFeed already uses this DATA_DIR") from exc
        yield


def _setup_logging(verbose: bool) -> None:
    logging.basicConfig(
        level=logging.DEBUG if verbose else logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
        stream=sys.stdout,
    )
    # Request logs can contain private feed URLs and their query strings.
    for name in ("httpx", "httpcore"):
        logging.getLogger(name).setLevel(logging.WARNING)


def _load_config_keep_last(path, last):
    try:
        return load_app_config(path)
    except ConfigError as exc:
        log.warning("config invalid, keeping previous: %s", exc)
    return last


class _Service:
    def __init__(self, settings):
        self.settings = settings
        self.db = Database(settings.data_dir / "signalfeed.db")
        self.http = httpx.Client(timeout=30.0, transport=PublicFetchTransport(), trust_env=False)
        self.pacer = RequestPacer(settings.source_request_delay_seconds)
        # The LLM gets its own client with a long timeout: local 27B models
        # can take well over a minute per article, far longer than a feed fetch.
        self.llm = OpenAICompatibleClient(
            base_url=settings.llm_base_url,
            model=settings.llm_model,
            api_key=settings.llm_api_key,
            timeout=float(settings.llm_timeout_seconds),
            json_schema=settings.llm_json_schema,
            max_tokens=settings.llm_max_tokens,
            detect_context=True,
            disable_reasoning=settings.llm_disable_reasoning,
        )
        self.feed_files: dict[str, object] = {}
        self._server: FeedServer | None = None
        self._last_config = None
        self._last_progress = None
        self._status_retry_at = 0.0

    def _refresh_feed_map(self, config) -> None:
        files = {
            feed.output_filename: self.settings.output_dir / feed.output_filename
            for feed in config.global_config.feeds.values()
        }
        self.feed_files.update(files)
        for name in self.feed_files.keys() - files.keys():
            del self.feed_files[name]
        self._last_config = config

    def _start_server(self) -> None:
        if not self.settings.http_enabled or self._server:
            return
        self._server = FeedServer(
            host=self.settings.http_host,
            port=self.settings.http_port,
            feeds=self.feed_files,
            base_url=self.settings.public_base_url,
            status_path=self.settings.output_dir / STATUS_FILENAME,
        )
        self._server.start_serving()
        log.info("serving feeds on port %d", self._server.port)

    def _reload(self):
        config = _load_config_keep_last(
            self.settings.config_path, self._last_config
        )
        if config is None:
            log.error("no valid configuration available yet; skipping cycle")
            return None
        self._refresh_feed_map(config)
        self._start_server()
        return config

    def _pipeline(self, config, db, stopping=None):
        return Pipeline(
            self.settings, config, db, self.llm, self.http,
            now_fn=lambda: datetime.now(timezone.utc), stopping=stopping, pacer=self.pacer,
        )

    def cycle(self, stopping=None) -> bool:
        config = self._reload()
        if config is None:
            return False
        pipeline = self._pipeline(config, self.db, stopping)
        pipeline.run_cycle()
        self._write_progress(pipeline)
        return True

    def _write_progress(self, pipeline: Pipeline, *, evaluating: bool = False) -> None:
        now = monotonic()
        if now < self._status_retry_at:
            return
        progress = pipeline.progress(evaluating=evaluating)
        if progress == self._last_progress:
            return
        payload = {"updated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
                   **progress}
        try:
            write_atomic(self.settings.output_dir / STATUS_FILENAME,
                         json.dumps(payload, indent=2, sort_keys=True) + "\n")
        except OSError as exc:
            log.warning("processing status write failed (%s); retry in 30s", type(exc).__name__)
            self._status_retry_at = now + 30
        else:
            self._last_progress = progress

    def run(self, stop: Event) -> None:
        """One scheduler, one source worker and exactly one model worker."""
        interval = self.settings.poll_interval_minutes * 60
        next_poll = monotonic()
        next_model_check = next_poll
        wake = Event()
        poll = evaluation = config = publisher = None

        def work(config, action):
            db = Database(self.db.path, initialize=False)
            try:
                pipeline = self._pipeline(config, db, stop.is_set)
                return action(pipeline)
            finally:
                db.close()

        def evaluate(pipeline):
            summary = CycleSummary()
            return summary if pipeline.evaluate_next(summary) else None

        def submit(executor, config, action):
            task = executor.submit(work, config, action)
            task.add_done_callback(lambda _: wake.set())
            return task

        with (ThreadPoolExecutor(1, thread_name_prefix="feeds") as feeds,
              ThreadPoolExecutor(1, thread_name_prefix="model") as model):
            try:
                while not stop.is_set():
                    wake.clear()
                    now = monotonic()
                    refresh = False
                    polled = poll is not None and poll.done()
                    if polled:
                        summary = poll.result()
                        log.info("poll done: sources=%d new=%d excluded=%d duplicates=%d errors=%d",
                                 summary.sources, summary.new_items, summary.excluded,
                                 summary.duplicates, len(summary.errors))
                        poll = None
                        next_model_check = now
                    if poll is None and now >= next_poll:
                        next_poll = now + interval
                        config = self._reload()
                        if config is not None:
                            publisher = self._pipeline(config, self.db)
                            poll = submit(feeds, config, Pipeline.collect)
                            refresh = True
                            cutoff = datetime.now(timezone.utc) - timedelta(
                                days=self.settings.retention_days)
                            self.db.prune_summaries(cutoff)

                    if publisher is not None:
                        # The scheduler alone writes RSS files and consumes digest slots.
                        publisher.publish(CycleSummary(), refresh=refresh, bootstrap=True)
                    if evaluation is not None and evaluation.done():
                        result = evaluation.result()
                        evaluation = None
                        next_model_check = now if polled or result is not None else now + 1
                    if publisher is not None:
                        if evaluation is None and now >= next_model_check:
                            if publisher.model_ready():
                                evaluation = submit(model, config, evaluate)
                            else:
                                next_model_check = now + 1
                        self._write_progress(
                            publisher, evaluating=evaluation is not None and not evaluation.done()
                        )
                    # Check the wall clock even when an HTTP or model request is blocked.
                    wake.wait(min(1, max(0, next_poll - monotonic())) if poll is None else 1)
            finally:
                stop.set()

        # A graceful stop lets the last response finish and persists its publication.
        if publisher is not None:
            publisher.publish(CycleSummary(), refresh=False, bootstrap=True)
        if evaluation is not None:
            evaluation.result()
        if publisher is not None:
            self._write_progress(publisher)

    def close(self) -> None:
        if self._server:
            self._server.shutdown()
        self.http.close()
        self.llm.close()
        self.db.close()


def _cmd_run(args: argparse.Namespace) -> int:
    settings = settings_from_env()
    stop = Event()
    with _instance_lock(settings.data_dir):
        service = _Service(settings)
        previous = {sig: signal.signal(sig, lambda *_: stop.set())
                    for sig in (signal.SIGTERM, signal.SIGINT)}
        try:
            service.run(stop)
        finally:
            for sig, handler in previous.items():
                signal.signal(sig, handler)
            service.close()
    return 0


def _cmd_once(args: argparse.Namespace) -> int:
    settings = settings_from_env()
    with _instance_lock(settings.data_dir):
        service = _Service(settings)
        try:
            return 0 if service.cycle() else 1
        finally:
            service.close()


def _cmd_check_config(args: argparse.Namespace) -> int:
    settings = settings_from_env()
    try:
        config = load_app_config(settings.config_path)
    except ConfigError as exc:
        print(f"INVALID: {exc}", file=sys.stderr)
        return 1
    feeds = config.feed_names()
    print(f"config OK: {settings.config_path}")
    print(f"feeds: {', '.join(sorted(feeds))}")
    for source in config.sources:
        flag = "" if source.target_feed in feeds else "  [unknown target_feed]"
        print(f"  - {source.id} -> {source.target_feed}{flag}")
    print(f"llm: {settings.llm_model} @ {settings.llm_base_url}")
    print(f"poll: {settings.poll_interval_minutes}m, "
          f"digest: {settings.digest_time} ({settings.timezone_name})")
    return 0


def _cmd_resume_model(args: argparse.Namespace) -> int:
    settings = settings_from_env()
    with _instance_lock(settings.data_dir):
        db = Database(settings.data_dir / "signalfeed.db")
        try:
            if db.resume_model():
                log.info("model block cleared; start the worker to resume evaluation")
            else:
                log.info("model evaluation was not blocked")
        finally:
            db.close()
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="signalfeed")
    parser.add_argument("-v", "--verbose", action="store_true")
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("run", help="run the service loop (poll, evaluate, publish, serve)")
    sub.add_parser("once", help="run a single cycle and exit")
    sub.add_parser("check-config", help="validate config.yaml and print a summary")
    resume = sub.add_parser("resume-model", help="clear a model block while the worker is stopped")
    resume.add_argument("--backend-idle", action="store_true", required=True,
                        help="confirm that the previous inference is no longer running")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    _setup_logging(args.verbose)
    dispatch = {"run": _cmd_run, "once": _cmd_once, "check-config": _cmd_check_config,
                "resume-model": _cmd_resume_model}
    try:
        return dispatch[args.command](args)
    except (ValueError, KeyError, OSError, ServiceAlreadyRunning) as exc:
        log.error("%s", exc)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
