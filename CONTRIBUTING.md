# Contributing to SignalFeed

Start with the [implementation plan](doc/implementation_plan_signalfeed.md)
and [product requirements](doc/product_requirements_document_signalfeed.md).

- Use [GitHub Issues](https://github.com/ChristianKuehnel/SignalFeed/issues) to report bugs or discuss substantial changes before opening a pull request.
- Keep pull requests focused and explain what changed and why. Update the relevant documentation in `doc/` when behavior or requirements change.
- Run `python -m pip install -e '.[dev]'` and `python -m pytest` for code changes. The test suite does not require a live model.
- Do not commit credentials, API keys, or local configuration such as `config.yaml` or `.env`.
