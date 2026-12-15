# ADR-0003 — Target platform

- **Status:** accepted
- **Date:** 2026-12-15
- Addresses handover section 5: "Support x86_64 first with platform disclosure; ARM/native/emulated compatibility separately pinned and evaluated."

## Context

The development host is an **arm64** Mac. The Quickstart compose sets no `platform:` key,
and the measured consequence was that every image silently resolved to `linux/arm64`
(`artifacts/run-20261215T040552Z/quickstart/resolved-images.txt`). Platform was not a
decision there; it was an accident of the host. Two people on different machines would have
tested different binaries while believing they ran the same stack.

## Decision

**Pin `platform: linux/amd64` on every service, and disclose the emulation in every run manifest.**

- `PLATFORM=linux/amd64` in `.env`, applied to all four services in the Compose file.
- `registry.resolve_digest()` resolves the **platform-specific** digest from the manifest
  index, and raises `ImageUnavailable` -> `BLOCKED_ARTIFACT` if that platform is not
  published. It never silently falls back to another architecture.
- The server image's Gradle builder stage runs on `$BUILDPLATFORM` (native arm64) while the
  runtime stage targets `linux/amd64`. The shadowJar is pure bytecode, so this is sound and
  avoids a full Iceberg build under QEMU.
- The run manifest records host architecture and whether emulation was in effect.

## Consequences

- Local runs are emulated and therefore slower. Accepted: comparability with the declared
  primary platform matters more than local speed for a compatibility matrix.
- Results are comparable across machines and with CI.
- A native arm64 lane remains possible later, but it is a **separately pinned and separately
  reported** lane, never a silent substitution — exactly as handover section 5 requires.
