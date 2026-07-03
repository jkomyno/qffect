---
'qffect': patch
---

Make storage settlement token-fenced instead of lease-time-fenced: a job that finishes after lease expiry now completes, retries, fails, or releases normally unless another worker reclaimed it and rotated the token. Heartbeat and progress writes still require an active lease, and the storage contract now documents the runtime-clock skew assumption.
