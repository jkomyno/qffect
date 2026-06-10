# Deep Modules

A deep module has a small interface and hides meaningful implementation complexity. TDD should push qffect toward deep modules, not shallow pass-through wrappers.

## Good Depth In qffect

Prefer public APIs and service ports that express domain intent:

- enqueue a job
- reserve the next runnable job
- acknowledge completion
- retry with schedule metadata
- decode an external payload
- persist a queue event

These interfaces can hide validation, Schema transforms, persistence details, retry policy, clock usage, and concurrency control.

## Shallow Module Smells

Watch for:

- a service whose methods mirror a database table or SDK one-to-one
- exported helpers that only forward parameters
- tests that mainly assert forwarding behavior
- many public methods with little domain meaning
- callers that must know adapter-specific options or row shapes

When this happens, collapse helpers or move complexity behind a smaller domain interface.

## TDD Questions

Before adding the next test, ask:

- Can the behavior be expressed through an existing public interface?
- Would a caller understand this method without knowing the adapter?
- Can one domain-specific method replace several pass-through methods?
- Can Schema-backed input validation stay inside the module?
- Can a layer hide infrastructure setup from the caller?

Prefer fewer tests against deeper public behavior over many brittle tests against shallow helpers.
