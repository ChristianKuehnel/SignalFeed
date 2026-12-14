# SignalFeed

SignalFeed is a lightweight, self-hosted service that turns noisy news streams into focused, readable RSS feeds. Configured via a single YAML file, it fetches RSS/Atom feeds (and optional web sources or full texts), applies rule-based pre-filters and deduplication, evaluates relevance using LLMs (including optional triage/decision models), summarizes relevant items, and publishes them as standard RSS feeds for any reader.

Key Features:

YAML-driven configuration: Define feeds, target outputs, regex pre-filters, and source-specific LLM prompts in one place.

Noise & cost reduction: Deduplicates seen items, skips paywalled/unwanted headlines upfront, and optionally pairs a fast triage/decision step with a stronger summarization model.

Reader-native output: Serves clean, curated RSS/Atom XML feeds ready for any standard RSS reader—read on your own schedule.

## Project status

The first implementation reads RSS/Atom, classifies and summarizes articles
with a local OpenAI-compatible model, and serves RSS 2.0. Urgent items appear
after polling; other entries wait for the daily digest.
See the [implementation plan](doc/implementation_plan_signalfeed.md) for scope
and the [architecture draft](doc/architecture_document_signalfeed.md) for background.

## Configuration template

Copy [config.example.yaml](config.example.yaml) to `config.yaml` if you do not already have a local copy. Replace the placeholder feed URL and adapt the output feed and filtering rules to your needs. `config.yaml` is ignored by Git; keep credentials in environment variables.

## Run with rootless Podman

The [SignalFeed container](https://github.com/ChristianKuehnel/SignalFeed/pkgs/container/signalfeed)
is built for Linux x86-64 by GitHub Actions. No local build is needed.
Use `:v0.2.2` to pin [version 0.2.2](https://github.com/ChristianKuehnel/SignalFeed/releases/tag/v0.2.2),
`:latest` to follow `main`, or `:sha-<full-commit-sha>` to pin a specific
main-branch build.

1. In your deployment directory, put `config.yaml` in a dedicated `config/`
   directory and keep `.env` alongside `config/`. Download any missing example
   files:

   ```sh
   mkdir -p config
   base=https://raw.githubusercontent.com/ChristianKuehnel/SignalFeed/main
   [ -e config/config.yaml ] || curl -fsSL "$base/config.example.yaml" -o config/config.yaml
   [ -e .env ] || curl -fsSL "$base/.env.example" -o .env
   ```

   Edit `config/config.yaml` as described above. In `.env`, set `LLM_BASE_URL` to the
   llama.cpp API base (ending in `/v1`), `LLM_MODEL` to its model ID, and
   `TIMEZONE` to your IANA time zone. If the private endpoint uses plain HTTP,
   set `LLM_ALLOW_HTTP=1`. For Nextcloud, optionally set `PUBLIC_BASE_URL` to
   the feed service URL reachable by the Nextcloud server.
2. Pull the image and start the service:

   ```sh
   mkdir -p data output
   podman pull ghcr.io/christiankuehnel/signalfeed:v0.2.2
   podman run --name signalfeed --userns=keep-id --stop-timeout 630 --env-file .env \
     -p 127.0.0.1:8080:8080 \
     -v "$PWD/config:/config:ro,Z" \
     -v "$PWD/data:/data:Z" -v "$PWD/output:/output:Z" \
     ghcr.io/christiankuehnel/signalfeed:v0.2.2
   ```

3. Open `http://localhost:8080/` for the feed paths. If Nextcloud runs on
   another host or in another network namespace, route those paths through
   your private network or an HTTPS reverse proxy that Nextcloud can reach.
   Subscribe in Nextcloud News, then sync your iOS client. Nextcloud's polling
   and iOS sync can add delay.

For Docker, use `--mount "type=bind,src=$PWD/config,dst=/config,readonly"`
in `docker run`. Both mounts put the file at the image's default
`CONFIG_PATH`, `/config/config.yaml`.

Mounting the directory lets SignalFeed see atomic replacements of
`config.yaml` on the host. A file bind mount can keep pointing to the old
file after replacement. If you're migrating from a file bind mount, put your
existing `config.yaml` in `config/` and recreate the container once with the
directory mount, reusing your data and output mounts.

After that, a valid update to `config/config.yaml` takes effect at the start
of the next scheduled poll without a restart. A poll already in progress
finishes with the configuration it started with. SignalFeed logs invalid
updates and keeps using the last valid configuration.

If GHCR denies an anonymous pull, the package owner must make the package
public in its GitHub package settings, or you can sign in with `podman login
ghcr.io` using credentials that can read the package.

Model requests are strictly sequential. Do not start a second worker against
the same model server. For transient failures such as a complete HTTP 500
response, SignalFeed retries with exponential backoff (5 seconds to 5 minutes)
without restarting. Following a disconnect, read timeout, or other failure
that may leave inference running remotely, SignalFeed pauses only model
evaluation. The pause survives restarts; source polling and publication of
already evaluated items continue. An HTTP health check against the model
server cannot establish that the previous inference is no longer running.

To resume after an uncertain request, stop the worker and confirm that the
previous inference has finished (or has been cancelled). With the same
`DATA_DIR` mounted, run `signalfeed resume-model --backend-idle`, then start
the worker again. The command refuses to run while the worker is active.
When stopping the container, allow at least the configured
`LLM_TIMEOUT_SECONDS` for the current request to end.

Feed polling and the daily digest continue while the model is busy. The digest
only includes articles evaluated by publication time; late results wait for
the next digest unless urgent.

Immediate publication is disabled by default. Set `allow_urgent: true` only
on sources you trust to trigger it. Without this opt-in, eligible articles go
to the digest even if the model considers them urgent. Model judgments and
summaries can still be influenced by source content.

Invalid model replies are retried per article, up to three invalid replies
total, without blocking other articles. Deferred articles remain queued
within the configured retention window, even if they disappear from the
source feed. Set `LLM_JSON_SCHEMA=1` if your backend supports strict
`json_schema` chat completions; otherwise the default is `json_object`.
In both cases scores must be integers from 1 to 10.

Set `LLM_DISABLE_REASONING=1` to request `reasoning_effort: "none"` from a
compatible backend, such as Ollama with Qwen3.5. This leaves more of the
output budget for the JSON reply. If the backend rejects this option, unset
it to use the model's default behavior.

For llama.cpp, SignalFeed reads the active context window from `/props`
and counts the tokens in the chat prompt via
`/v1/chat/completions/input_tokens` (or `/apply-template` and `/tokenize` on
older versions). It caps the requested output at the space left after the
prompt and a small reserve. `LLM_MAX_TOKENS` remains the upper bound. If a
reverse proxy does not expose these endpoints, or the backend does not
support them, SignalFeed uses the configured limit. If a measured prompt
leaves too little space for a useful reply, the error report suggests
shortening the input or increasing the server's context window.

Feed fetch and model evaluation failures are bundled into a single
`SignalFeed: Verarbeitungsfehler` entry per affected feed and daily digest
slot, with counts for repeated failures. Errors from `signalfeed once` are
published together at the end of the run if the slot is due. New failures
after a report has been published wait for the next slot, even across a
restart. Each error line includes the SignalFeed version that recorded it.
No report is added when there are no failures.

For the Podman setup above, run `podman logs --since 24h signalfeed` to see
individual failures and their retry status. RSS groups model failures by
source and cause (for example, truncated output or invalid JSON); the logs
also name fields that failed validation, without including their values,
article content, or raw model replies.

`/health` only checks HTTP availability. The worker writes `status.json`
alongside the RSS files, and the built-in server exposes it at `/status.json`.
If you use a separate read-only file server, serve that file from the same
volume and disable caching for it. Monitor `last_successful_poll_at` for each
feed against `poll_interval_seconds` to detect stale processing; a successful
poll with zero new articles still advances it. The model state separately
shows `ready`, `running`, `backoff`, or `blocked`. `last_feed_write_at` tracks
successful XML writes; `last_publication_at` only advances when new items
were published. The last valid XML remains available during an outage.

Feed and article downloads share a one-second minimum interval per hostname,
including redirects. Adjust it with
`SOURCE_REQUEST_DELAY_SECONDS`.

The hostname in each source's `url` is allowed for both feed and article
downloads. Add any additional feed redirect hosts to `allowed_feed_hosts` and
other article hosts or article redirect hosts to `allowed_article_hosts` on
that source. These lists accept exact hostnames or patterns such as
`*.example.com`, which covers subdomains but not `example.com` itself. Fetches
use direct HTTPS connections to public IP addresses only, so private RSS
bridges and environment-configured fetch proxies are not supported. The model
endpoint is configured separately and can still be on a private network.
The RSS report and service logs identify downloads blocked by these protections
and suggest what to check or change. For blocked full-text downloads, SignalFeed
uses the feed teaser and continues evaluating the article.

### Troubleshooting

Start with the stage in the RSS report: `Feed-Abruf` points to the source;
`Modellbewertung` points to the model endpoint or its reply. If RSS itself
stops updating, check the service logs and `/status.json` first.

| What you see | What to check |
| --- | --- |
| `Feed-Abruf: ReadTimeout` or `ConnectError` | Check whether the feed URL responds from the worker's network. If several sources fail at once, check DNS and outbound connectivity there. `LLM_TIMEOUT_SECONDS` does not affect feed downloads. |
| `Feed-Abruf: HTTP 403`, `404`, `429`, or `unparseable feed` | Check for a login page or publisher block (`403`), an obsolete URL (`404`), or rate limiting (`429`). For `429`, increase `SOURCE_REQUEST_DELAY_SECONDS` or poll less often with `POLL_INTERVAL_MINUTES`. For `unparseable feed`, verify the URL returns RSS or Atom rather than an HTML page. |
| `Modellbewertung: HTTP 401` or `403` | Check `LLM_API_KEY` and whether the model server or proxy grants access to the configured endpoint. |
| `Modellbewertung: HTTP 400` or `404` | Check the model server logs, `LLM_BASE_URL` and `LLM_MODEL`. For `400`, check whether the endpoint supports the requested response format, particularly if `LLM_JSON_SCHEMA=1` is set. |
| Model state `backoff` or `blocked` | During `backoff`, SignalFeed retries automatically; check the model server if failures persist. For `blocked`, follow the recovery procedure above after verifying that the previous inference is no longer running. |
| Model reply truncated, empty, or invalid | For truncation, ask for a shorter summary and check `LLM_MAX_TOKENS` (default: 4096) and the model server's output and context limits. The log shows the requested limit and any token counts the server reports. Some models use part of the output budget for reasoning. For empty output, check that the server returns text in `choices[0].message.content`. For invalid JSON or a schema error, check the field diagnostics in the logs and enable `LLM_JSON_SCHEMA=1` if supported. |
| RSS is stale and `/status.json` shows `write_error` | Check that `OUTPUT_DIR` is writable by the container user and that it has free space. If `/status.json` is also stale, check the service logs: the same directory problem can prevent it from being updated. |
| Logs say `config invalid, keeping previous` | Run `signalfeed check-config` with the same configuration as the worker and fix the reported error. The running service continues with its last valid configuration if it has one. |

## Development

```sh
python -m pip install -e '.[dev]'
python -m pytest
signalfeed check-config
```

## Contributing

See the [contribution guide](CONTRIBUTING.md) for how to propose changes.

## License

SignalFeed is licensed under the [Apache License 2.0](LICENSE).
