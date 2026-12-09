# go-redismq

Redis Streams-backed message queue library. Go 1.25, module `github.com/Orfeo42/go-redismq/v3`, package `redismq`. Dependency-free beyond `github.com/redis/go-redis/v9` and `github.com/stretchr/testify` (test-only).

## Critical Workflow Rules

- Do not modify `.go` files without running `just build` and `just test` afterward.
- Do not commit, push, or open PRs unless explicitly asked.
- Never use destructive git commands (stash, checkout, reset, clean, rebase, merge, branch switching) unless explicitly asked.
- Read every file before editing it.

## Repository Intelligence

- Before searching source by hand, grep `.ai-docs/symbols.tags` for "where is X defined" (ctags output: symbol, file, line, signature) and check `.ai-docs/structure.txt` for the directory layout.
- Both files are generated locally and NOT tracked in git (`.ai-docs/` is in `.gitignore`). If missing or stale, regenerate with `just ai-update` — do this after adding/moving packages or changing public symbols.

## Architecture

- Root package `redismq` is a façade: 7 files, 463 lines total (`doc.go` 39, `types.go` 43, `errors.go` 45, `client.go` 173, `options.go` 87, `logger.go` 56, `config.go` 20). Declarations only — type aliases, option constructors, the `Client` struct that wires dependencies in `New()`, and thin delegating methods. No business logic lives at root; every method on `*Client` (`Send`, `SendTransaction`, `SendDelay`, `Invoke`, `RegisterInvoke`, `RegisterListener`, `RegisterChecker`) is a one-line delegation into an `internal/` engine.
- All logic lives under `internal/`, in an acyclic layered graph:
  - **Layer 0** (no imports of any other internal package): `mqtype` (core types: `Message`, `Action`, `TransactionStatus`, `MQTopicEnum`, listener/checker interfaces), `logging` (the `Logger`/`AttrLogger` adapter framework), `logattr` (imports `mqtype` + `streamname`; shared `slog.Attr` builders), `streamname` (stream/queue key naming), `idgen` (ID generation), `jsonutil` (JSON marshal helpers).
  - **Layer 1**: `traceio` (imports `mqtype`; trace-ID stamping/extraction), `registry` (imports `logging`, `mqtype`, `streamname`; listener/checker registration and lookup). Neither is imported by any Layer 2 engine directly — root wires concrete Layer 1 instances into Layer 2 engines through each engine's own narrow interface (see next point).
  - **Layer 2** (the engines — `producer`, `delayqueue`, `invoke`, `consumer`, `txchecker`): each imports only Layer 0 packages (`logattr`, `logging`, `mqtype`, plus `streamname`/`idgen`/`jsonutil` where needed). **They never import each other, and never import `traceio` or `registry` directly.**
  - **Layer 3**: root `redismq`, which imports everything and performs all wiring in `client.go`'s `New()`.
- Verified with a direct import grep per package — the graph above is exact, not approximate.


## Commands (see `justfile` for the authoritative list)

- `just setup-hooks` — one-time: point `core.hooksPath` at `.hooks/`.
- `just validate` — lint (`golangci-lint run`); this is also what `.hooks/pre-commit` runs.
- `just format [dir]` — `golangci-lint run --fix` (auto-fixes what it can).
- `just build [dir]`, `just test [dir]`, `just test-short [dir]` — default `dir=./...`.
- `just lint-sh` — shellcheck over `.hooks/pre-commit`, `.hooks/pre-push`, and the `.scripts/*.sh` scripts including `ai-gen-context.sh`.
- `just lint-nilaway [dir]` — `.scripts/nilaway-check.sh`.
- `just ai-update` — regenerate `.ai-docs/structure.txt` and `.ai-docs/symbols.tags`.

## Rules by area

Each file under `.claude/rules/` loads by itself when a file matching its paths is read or edited; before creating a NEW file in an area not touched yet in the session, read the matching rule file first.

| Rule file | Loads for | Covers |
| --- | --- | --- |
| `.claude/rules/design-decisions.md` | `internal/**/*.go`, `types.go`, `client.go` | Alias types in root and consumer-side interfaces |
| `.claude/rules/logging.md` | `internal/**/*.go`, `logger.go`, `.golangci.yml` | Caller-skip invariant and logging conventions |
| `.claude/rules/guard-tests.md` | `**/*.go`, `guard_test.go`, `.golangci.yml` | `guard_test.go` repo-wide invariants |
| `.claude/rules/testing.md` | `**/*_test.go`, `**/*_mock.go`, `justfile` | Test and mock conventions |
| `.claude/rules/known-issues.md` | `internal/txchecker/txchecker.go`, `internal/consumer/consumer.go`, `internal/producer/producer.go` … | Deliberate discarded errors, ReconsumeMax gap, removed linters |
