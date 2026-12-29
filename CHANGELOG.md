# Changelog

Notable user-facing changes are recorded here.

## Unreleased

- Remove workspace-specific sibling checkout instructions from the README.
- Install the built wheel and source distribution into isolated targets and import the installed
  package in CI.
- Reject duplicate JSON keys and non-standard constants when decoding legacy Orbit envelopes.
- Add typed event definitions and an application client that validate exact schema versions and
  bound serialized payloads.
- Add CloudEvents 1.0 structured JSON helpers with compatibility for the previous Orbit envelope.
