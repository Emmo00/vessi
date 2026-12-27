# Day-one spikes (S1–S5)

Status: **pending** (not yet run against a real virtax cluster or stock v1.38.0 kubelet).

Read <https://docs.virtax.dev/concepts/points> before running S1. Record exact commands, raw output, and conclusions here.

| ID | Question | Status | Result |
| --- | --- | --- | --- |
| S1 | Can the Rust SDK boot an image, capture it and start a second machine with memory intact? | pending | — |
| S2 | Does the clone get a new, working network address? What happens to its hostname? | pending | — |
| S3 | Can the Vessi node and other pods reach a machine's address? | pending | — |
| S4 | Can program output and exit code be read? | pending | — |
| S5 | Does a stock v1.38.0 kubelet register a node with a minimal fake `vessid`? | pending | — |

## Commands and raw output

### S1 — Boot, capture point, restore with memory intact

```text
Pending: run `vessictl spike s1` against a real virtax cluster.
```

### S2 — Clone network address and hostname

```text
Pending: run `vessictl spike s2` against a real virtax cluster.
```

### S3 — Reachability from node and other pods

```text
Pending: run on deployment server with virtax + kubelet.
```

### S4 — Program output and exit codes (0 and 7)

```text
Pending: run `vessictl spike s4` against a real virtax cluster.
```

### S5 — Stock v1.38.0 kubelet registers node with minimal `vessid`

```text
Pending: start `vessid --fake --socket /run/vessi/vessid.sock` and point kubelet v1.38.0 at it.
```
