# SignalFeed

SignalFeed is a lightweight, self-hosted service that turns noisy news streams into focused, readable RSS feeds. Configured via a single YAML file, it fetches RSS/Atom feeds (and optional web sources or full texts), applies rule-based pre-filters and deduplication, evaluates relevance using LLMs (including optional triage/decision models), summarizes relevant items, and publishes them as standard RSS feeds for any reader.

Key Features:

YAML-driven configuration: Define feeds, target outputs, regex pre-filters, and source-specific LLM prompts in one place.

Noise & cost reduction: Deduplicates seen items, skips paywalled/unwanted headlines upfront, and optionally pairs a fast triage/decision step with a stronger summarization model.

Reader-native output: Serves clean, curated RSS/Atom XML feeds ready for any standard RSS reader—read on your own schedule.

## Project status

SignalFeed is in the design phase; this repository does not yet contain a runnable service.
See the [product requirements](doc/product_requirements_document_signalfeed.md) for the planned behavior and the [architecture document](doc/architecture_document_signalfeed.md) for the proposed design.

## Configuration template

Copy [config.example.yaml](config.example.yaml) to `config.yaml` if you do not already have a local copy. Replace the placeholder feed URL and adapt the output feed and filtering rules to your needs. `config.yaml` is ignored by Git; keep credentials in environment variables.

## Contributing

See the [contribution guide](CONTRIBUTING.md) for how to propose changes.

## License

SignalFeed is licensed under the [Apache License 2.0](LICENSE).
