# SignalFeed implementation plan

This plan records the agreed first delivery. Where it differs from the original
[PRD](product_requirements_document_signalfeed.md) or
[architecture draft](architecture_document_signalfeed.md), this plan defines the MVP.

## Decisions

- Python 3.12+, SQLite, one process, one instance per state directory. Deploy
  under rootless Podman with a read-only config mount and persistent data/output.
- Input is RSS or Atom. An external RSS-Bridge URL is just another feed.
  Extracting article text from linked pages is optional; fall back to the feed
  excerpt. Discovering articles on feedless websites is out of scope.
- Use `config.yaml`, default `/config/config.yaml` in the container. Load and
  validate on each cycle; a broken edit keeps the last valid configuration.
- Send a bounded article excerpt/full text to a local Qwen 3.8 27B via
  llama.cpp's OpenAI-compatible Chat Completions API. Start with one call per
  article for scoring, inclusion, urgency and a German summary. Validate the
  response. Transient failures leave the article eligible for a later poll.
  Endpoint and model ID are local environment settings. Send exactly one
  model request at a time; the next request waits for the response. A process
  lock prevents a second worker from sharing the same data directory. As of
  [#1](https://github.com/ChristianKuehnel/SignalFeed/issues/1), if an interrupted
  request may still be running, pause model evaluation across restarts rather
  than stopping the whole worker. Polling and publication continue. To resume,
  stop the worker, verify that the previous inference is no longer running, run
  `signalfeed resume-model --backend-idle` with the same data directory, and
  restart the worker. Run only one SignalFeed instance per model server.
- Poll every 30 minutes by default. After passing relevance filtering, publish
  urgent items as soon as they are classified. An item is urgent only if the source
  describes a concrete impact now or within 24 hours (e.g. a closure, strike,
  outage or imminent deadline). No urgency merely because a story is recent.
  Release evaluated standard entries in the daily digest at 07:00 in the
  configured time zone, independently of polling and model processing.
  A missed digest catches up on startup. Results after the digest wait for the
  next slot unless urgent. Polling, model evaluation and publication run
  independently. Pending articles survive restarts in SQLite.
- Space feed and article downloads, including redirects, by at least one
  second per hostname (`SOURCE_REQUEST_DELAY_SECONDS`).
- Produce one RSS 2.0 feed per target; keep at most 100 entries from the last
  seven days (both limits configurable). Retain minimal deduplication state
  after pruning old summaries. No trend synthesis, UI, accounts or direct
  Nextcloud API integration.

## Implementation and verification

1. Validate YAML and runtime settings; add a sample deployment environment.
2. Implement RSS/Atom polling, title filters, optional full text and SQLite
   deduplication by normalized URL or source-scoped GUID per target feed.
3. Implement Chat Completions, schema validation and priority assignment.
4. Persist publication state, generate RSS atomically and serve it over HTTP.
5. Add automated tests with fixture feeds, a fake model, a deterministic clock,
   real SQLite and an HTTP smoke test. Build a non-root container and document
   deployment, including the private HTTP endpoint opt-in.
6. Perform and record the manual end-to-end acceptance below.

## Manual acceptance record

**Reported result:** The operator confirmed that SignalFeed works in their
setup. Filter rules still need tuning. The individual checks below have not
been separately confirmed, so the full end-to-end acceptance remains open.

| Check | Pass criterion | Result |
| --- | --- | --- |
| Rootless deployment | SignalFeed runs under rootless Podman with a read-only configuration mount and persistent data and output volumes. | Not confirmed |
| Live model | The worker uses the model ID reported by the actual llama.cpp server and successfully evaluates a fresh article. | Not confirmed |
| Both RSS feeds | A fresh, relevant article is published to each configured feed and both feeds are reachable from the Nextcloud server. | Not confirmed |
| Nextcloud News | Both subscriptions import their new articles on a subsequent refresh. | Not confirmed |
| iOS client | The same new articles appear in the iOS client after synchronization. | Not confirmed |

Record the test date, container tag or digest, model ID, and the result for
each check. Use a fresh article per feed to distinguish an update from
cached content. Nextcloud's polling interval and iOS synchronization can
add latency; urgent RSS publication is not a push notification.
