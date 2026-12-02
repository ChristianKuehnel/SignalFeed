"""Command-line entry point: run the service or single-cycle operations."""

from __future__ import annotations

import argparse
import fcntl
import logging
import signal
import sys
from threading import Event
from contextlib import contextmanager
from datetime import datetime, timezone

import httpx

from .config import ConfigError, load_app_config, settings_from_env
from .db import Database
from .llm import LLMRequestUncertain, OpenAICompatibleClient
from .pipeline import Pipeline
from .server import FeedServer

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
        self.http = httpx.Client(timeout=30.0)
        # The LLM gets its own client with a long timeout: local 27B models
        # can take well over a minute per article, far longer than a feed fetch.
        self.llm = OpenAICompatibleClient(
            base_url=settings.llm_base_url,
            model=settings.llm_model,
            api_key=settings.llm_api_key,
            timeout=float(settings.llm_timeout_seconds),
        )
        self.feed_files: dict[str, object] = {}
        self._server: FeedServer | None = None
        self._last_config = None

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
        )
        self._server.start_serving()
        log.info("serving feeds on port %d", self._server.port)

    def cycle(self, stopping=None) -> bool:
        config = _load_config_keep_last(
            self.settings.config_path, self._last_config
        )
        if config is None:
            log.error("no valid configuration available yet; skipping cycle")
            return False
        self._refresh_feed_map(config)
        self._start_server()
        pipeline = Pipeline(
            self.settings, config, self.db, self.llm, self.http,
            now_fn=lambda: datetime.now(timezone.utc), stopping=stopping,
        )
        pipeline.run_cycle()
        return True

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
        previous = signal.signal(signal.SIGTERM, lambda *_: stop.set())
        try:
            while not stop.is_set():
                service.cycle(stop.is_set)
                stop.wait(settings.poll_interval_minutes * 60)
        except KeyboardInterrupt:
            log.info("shutting down")
        finally:
            signal.signal(signal.SIGTERM, previous)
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


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="signalfeed")
    parser.add_argument("-v", "--verbose", action="store_true")
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("run", help="run the service loop (poll, evaluate, publish, serve)")
    sub.add_parser("once", help="run a single cycle and exit")
    sub.add_parser("check-config", help="validate config.yaml and print a summary")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    _setup_logging(args.verbose)
    dispatch = {"run": _cmd_run, "once": _cmd_once, "check-config": _cmd_check_config}
    try:
        return dispatch[args.command](args)
    except (ValueError, KeyError, OSError, ServiceAlreadyRunning, LLMRequestUncertain) as exc:
        log.error("%s", exc)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
