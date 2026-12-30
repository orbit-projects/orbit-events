# Changelog

Notable user-facing changes are recorded here.

## Unreleased

- Reject duplicate JSON keys produced by custom payload serializers or untyped envelopes instead of
  silently keeping one value.
- Remove source-file and manifest filename inventories from the public architecture and development
  guides.
- Remove workspace-specific sibling checkout instructions from the README.
- Install the built wheel and source distribution into isolated targets and import the installed
  package in CI.
- Reject duplicate JSON keys and non-standard constants when decoding legacy Orbit envelopes.
- Add typed event definitions and an application client that validate exact schema versions and
  bound serialized payloads.
- Add CloudEvents 1.0 structured JSON helpers with compatibility for the previous Orbit envelope.
