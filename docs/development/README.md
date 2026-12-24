# Orbit Events: development

This package owns typed event definitions on top of Orbit Core's transport contract. Broker
protocols and SDKs belong in separately installable adapters. Changes to the event envelope or
delivery contract need coordinated review in Core and every broker adapter.

## Local setup and checks

From the repository root:

```bash
python -m pip install -e '.[dev]' build
pytest
ruff check src tests
ruff format --check src tests
mypy
python -m pip install --upgrade 'setuptools>=84.1.0'
pip-audit --skip-editable --progress-spinner off
python -m build
```

The unit tests use a fake Core transport and no broker credentials. They cover payload validation,
JSON size bounds, schema-version checks, transport delegation, and error-message safety. They do
not validate broker retries, acknowledgments, delivery guarantees, schema rollout, or hosted CI.

## Changing an event contract

- Treat event names and schema versions as public integration APIs. Do not silently change the
  meaning of an existing version.
- Keep serialization deterministic enough for the documented size bound, and retain the root JSON
  object requirement unless Core's event envelope contract changes.
- Avoid exceptions that include rejected model values, payloads, or custom serializer details.
- Add regression tests for invalid payloads, custom serializers/validators, version mismatches,
  payload limits, cancellation, and transport ownership as relevant.
- Update examples and all package guides, and coordinate consumer rollout guidance with the
  selected broker adapters.

## Release readiness

Before publishing a release, verify the package metadata, changelog, and built artifacts together.
Confirm that the wheel and source distribution contain the documented public API, license, and
typing marker. CI installs both built archives into separate temporary targets without resolving
dependencies and verifies the import comes from each target. Also confirm that a clean installation
works with the supported Python versions and the declared Core and Pydantic dependency ranges.
Keep the alpha version and prerelease status aligned across `pyproject.toml`, the changelog, and
release notes.

Review event-contract changes against Core and each affected adapter. In particular, check that
event names and schema versions remain stable, CloudEvents 1.0 structured JSON encoding stays
compatible, and the legacy Orbit JSON envelope remains readable for the documented migration
period. Verify the 1 MiB default and 16 MiB hard payload limits, object-shaped JSON requirement,
exact schema-version validation, and payload-safe error behavior. Document consumer rollout steps
when producers or consumers need coordinated deployment.

State delivery behavior only at the level supported by Core and the selected adapter. Verify the
adapter-specific acknowledgment, retry, ordering, persistence, and dead-letter semantics before
making operational claims; this package does not provide exactly-once delivery or a schema
registry. Confirm that transport ownership and shutdown remain with the adapter plugin, and that
application handlers can use the documented idempotency approach for their chosen broker.

For release evidence, record local checks and hosted CI separately. Default tests use a fake Core
transport and do not establish broker delivery guarantees. Any live broker validation must identify
the adapter, broker version/configuration, and behavior exercised; do not present it as evidence for
other adapters. Check the final artifacts and release metadata before publication, and report any
unverified provider behavior explicitly.

Follow the contribution guide, governance, code of conduct, and security policy. Keep test payloads
synthetic and report local validation separately from live broker or hosted CI evidence.
