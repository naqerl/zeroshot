# Shared build-cache path handover

This is the hosted-service checklist for `openengine.shared-paths/v1`. It is additive on any
current discovery kind: the live platform still serves `zeroshot.native-v2-target/v3` with
`hosted-runs/v2` while serving newer extensions, so this optional extension must not be gated on
the repository's current `v5`/`v4` wire identifiers.

## Contract

Advertise `extensions.shared_paths` with the exact kind `openengine.shared-paths/v1` and up to four
`{scope, root, quotaBytes?}` paths. `scope` is unique; v1 uses `repository`. `root` is absolute,
at most 1024 bytes, has no control characters, whitespace, `//` or `..` segment, is not `/`, and is
byte-identical in every discovery response. A malformed marker means nothing durable; never fail a
run over it.

The server owns the mount, directory creation, writability, ownership, quota and LRU eviction. The
root must sit outside the workspace, `TMPDIR`, input seeds, checkpoints and export. Eviction is
independent of run retention. If the path cannot be honoured, return it cold (or omit it) with a
reason; the client proceeds without variables and no node fails.

The client sets only `CARGO_TARGET_DIR`, `GOCACHE` and `npm_config_cache` under the root as declared
`RuntimeEnvironment.variables`. The server must not derive, compute or rewrite those names, must
not set `CARGO_HOME` in v1, and must not widen a launch allowlist. Operator values win; a
`--cold-node` removes only client-authored names.

## Reporting

At preparation append one system safe-log record:

```text
Shared path: repository warm previousBytes=<bytes> lastUsed=<timestamp>
Shared path: repository cold reason=<quota|unavailable|...>
```

## Concurrency

One target directory per scope is shared by every node of a run and by concurrent runs of the same
repository. Cargo's exclusive target-directory lock serialises builds; go and npm caches tolerate
concurrent use. The wait is bounded only by the node's own deadline.

## Calibrated measurement

The local reference host was measured with a small Cargo fixture (`/var/tmp/zs-bench`, one `serde`
dependency) whose target directory was removed before the first attempt and reused for the second.
The same command was run both times; the binary hash proves the delivered tree was identical:

| Attempt | Mode | Wall time | Delivered tree (sha256) |
| ------- | ---- | --------- | ----------------------- |
| first | empty shared target | 3.907 s | `37280cba0ba91593398765e450e2cdd3725eb65425bddbcdd9149e8c286b8d99` |
| second | same shared target | 0.027 s | `37280cba0ba91593398765e450e2cdd3725eb65425bddbcdd9149e8c286b8d99` |

That pair recovered compiled dependencies (99.3% wall-time delta) on the local reference host. It
is a calibration of the mechanism, not a hosted-service benchmark: the hosted operator must repeat
the pair on its own mount and repository before promising a number. Dependency crates are reused
across runs regardless of checkout path; workspace members are reused only when the host checks one
scope out at the same absolute path. A warm target directory that still rehashes dependencies is
the input for cargo-home hardening as a separate host-specific duty, not a change to this contract.

## Out of scope

Capacity and an exhausted run volume belong to `2bjx`. Mounting, quota, eviction, ownership and the
host report line are this handover; the local reference host only ships the protocol, client wiring,
a real cache under its state root, and this requirement.
