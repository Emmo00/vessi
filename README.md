# Vessi

Kubernetes pods that resume warm, with their memory already loaded, built on [virtax](https://github.com/boxd-sh/virtax).

> Status: Phase 0 bootstrap in progress. No live cluster numbers or demo video yet.

## Overview

Vessi is a Kubernetes CRI runtime (`vessid`) and control CLI (`vessictl`) that runs each single-container pod as a virtax microVM and can start a new pod from a virtax **point** (a snapshot including memory) instead of booting it cold.

- `vessid`: serves Kubernetes CRI v1 (`v1.38.0`) `RuntimeService` and `ImageService` over a Unix domain socket.
- `vessictl`: `checkpoint`, `restore`, `inspect`, and spike runner (`spike`).
- Checkpoint/restore entry points:
  - **Direct CRI API (`vessictl`):** calls CRI `v1.38.0` `CheckpointPod` and `RestorePod`.
  - **Kubernetes annotation:** `vessi.dev/restore-from: <name>` (because stock kubelet `v1.38.0` does not drive `CheckpointPod` / `RestorePod` yet).

## Development

Prerequisites: Rust 1.100+ (Linux/WSL for building and running `vessid`). `protoc` is vendored via `protoc-bin-vendored`.

```sh
make check   # rustfmt --check, clippy -D warnings, unit/contract tests
make build   # build workspace binaries (vessid, vessictl)
```

## Documentation

- [Spikes S1–S5](docs/spikes.md)
- Conformance & `critest` results (planned in Phase 4): `docs/conformance.md`
- Raw test evidence (planned in Phases 1–4): `docs/evidence/`

## Known Limits

To be updated with spike findings (S1–S5). Out of scope by design: multi-container/init pods, volumes (including service account tokens), host network, host ports, live pod migration, cross-node restore, `spec.restoreFrom`. Restored pods inherit parent memory (including tokens, RNG state, and open connections).
