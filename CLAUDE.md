# go-redismq

Redis Streams-backed message queue library. Go (version in `go.mod`), module `github.com/Orfeo42/go-redismq/v3`, package `redismq`. Dependencies beyond the standard library are only `github.com/redis/go-redis/v9` and `github.com/google/uuid`, plus `github.com/stretchr/testify` (test-only).

## Critical Workflow Rules

- Do not modify `.go` files without running `just build` and `just test` afterward.
- Do not commit, push, or open PRs unless explicitly asked.
- Never use destructive git commands (stash, checkout, reset, clean, rebase, merge, branch switching) unless explicitly asked.
- Read every file before editing it.

## Repository Intelligence

- Before searching source by hand, grep `.ai-docs/symbols.tags` for "where is X defined" (ctags output: symbol, file, line, signature) and check `.ai-docs/structure.txt` for the directory layout.
- Both files are generated locally and NOT tracked in git (`.ai-docs/` is in `.gitignore`). If missing or stale, regenerate with `just ai-update` — do this after adding/moving packages or changing public symbols.

## Architecture

- Root package `redismq` is a façade (`doc.go`, `types.go`, `errors.go`, `client.go`, `options.go`, `logger.go`, `config.go`). Declarations only — type aliases, option constructors, the `Client` struct that wires dependencies in `New()`, and thin delegating methods. No business logic lives at root; every method on `*Client` (`Send`, `SendTransaction`, `SendDelay`, `Invoke`, `RegisterInvoke`, `RegisterListener`, `RegisterChecker`) is a one-line delegation into an `internal/` engine.
- All logic lives under `internal/`, in an acyclic layered graph:
  - **Layer 0** (imports no engine and no Layer 1 package): `mqtype` (core types: `Message`, `Action`, `TransactionStatus`, `MQTopicEnum`, listener/checker interfaces), `logging` (the `Logger`/`AttrLogger` adapter framework), `logattr` (imports `mqtype` + `streamname`; shared `slog.Attr` builders), `streamname` (stream/queue key naming), `idgen` (ID generation), `jsonutil` (JSON marshal helpers).
  - **Layer 1**: `traceio` (imports `mqtype`; trace-ID stamping/extraction), `registry` (imports `logging`, `mqtype`, `streamname`; listener/checker registration and lookup). Neither is imported by any Layer 2 engine directly — root wires concrete Layer 1 instances into Layer 2 engines through each engine's own narrow interface (see next point).
  - **Layer 2** (the engines — `producer`, `delayqueue`, `invoke`, `consumer`, `txchecker`): each imports only Layer 0 packages (`logattr`, `logging`, `mqtype`, plus `streamname`/`idgen`/`jsonutil` where needed). **They never import each other, and never import `traceio` or `registry` directly.**
  - **Layer 3**: root `redismq`, which imports everything and performs all wiring in `client.go`'s `New()`.
- Verified with a direct import grep per package — the graph above is exact, not approximate.

## Logging: the caller-skip invariant (the most dangerous thing to get wrong in this repo)

Applies to every Go file that makes a log call, in `internal/` and in the root package (`client.go` logs through `c.log.LogAttrs` too).

- `internal/logging/adapter.go` defines `const DirectCallerSkip = 2`. `(*Adapter).LogAttrs` (`internal/logging/adapter.go`) and `(*Bridge).LogAttrs` (`internal/logging/bridge.go`) both call `runtime.Callers(DirectCallerSkip, pcs[:])` to capture the `source` field (file:line) that ends up in the log record.
- This constant assumes every package calls the injected logger's `LogAttrs` method DIRECTLY at the logging call site, e.g. `c.log.LogAttrs(ctx, slog.LevelWarn, "...", attrs...)` as seen throughout `internal/consumer`, `internal/producer`, `internal/delayqueue`, `internal/invoke`, `internal/txchecker`, `internal/registry` and root `client.go`.
- If any file added a local wrapper function (e.g. a package-private `logAttrs(ctx, level, msg, attrs...)` helper that itself calls `c.log.LogAttrs(...)`), that adds one stack frame between the real call site and the skip-count, and EVERY `source` field logged from that package would silently point at the wrapper's line instead of the actual call site. This would not fail any test unless a pin test for that package's `source` field exists and is kept passing: check for `source`-field assertions in `*_test.go` files (`internal/logging/adapter_test.go`, `internal/logging/bridge_test.go`, the `*LogSourceResolvesTo*` tests in each engine package, and the `pin:` case in root `client_test.go`) before adding any such wrapper, and do not introduce one without updating/adding the pin test.

The logging conventions (static messages, key naming, `cause`) are in `.claude/rules/logging.md`.

## Commands (see `justfile` for the authoritative list)

- `just setup-hooks` — one-time: point `core.hooksPath` at `.hooks/`.
- `just validate` — lint (`.scripts/code-validate.sh`, which runs `golangci-lint run`); `.hooks/pre-commit` runs the same script.
- `just format [dir]` — `golangci-lint run --fix` (auto-fixes what it can).
- `just build [dir]`, `just test [dir]`, `just test-short [dir]` (via `gotestsum`, passing output filtered) — default `dir=./...`.
- `just lint-sh` — shellcheck over `.hooks/pre-commit`, `.hooks/pre-push`, and the `.scripts/*.sh` scripts including `ai-gen-context.sh`.
- `just lint-nilaway [dir]` — `.scripts/nilaway-check.sh`.
- `just build-test` — `.scripts/build-test.sh` (build and test script).
- `just ai-update` — regenerate `.ai-docs/structure.txt` and `.ai-docs/symbols.tags`.

## Rules by area

Each file under `.claude/rules/` loads by itself when a file matching its paths is read or edited; before creating a NEW file in an area not touched yet in the session, read the matching rule file first.

| Rule file | Loads for | Covers |
| --- | --- | --- |
| `.claude/rules/design-decisions.md` | `internal/**/*.go`, `types.go`, `client.go` | Alias types in root and consumer-side interfaces |
| `.claude/rules/logging.md` | `internal/**/*.go`, `client.go`, `logger.go`, `.golangci.yml` | Logging conventions (the caller-skip invariant is in `CLAUDE.md`) |
| `.claude/rules/guard-tests.md` | `**/*.go`, `guard_test.go`, `.golangci.yml` | `guard_test.go` repo-wide invariants |
| `.claude/rules/testing.md` | `**/*_test.go`, `**/*_mock.go`, `justfile` | Test and mock conventions |
| `.claude/rules/known-issues.md` | `internal/txchecker/txchecker.go`, `internal/consumer/consumer.go`, `internal/producer/producer.go` … | Deliberate discarded errors, ReconsumeMax gap, removed linters |
