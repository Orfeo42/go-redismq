---
paths:
  - "**/*_test.go"
  - "**/*_mock.go"
  - "justfile"
---

# Testing

- `testify` (`require`/`assert`) is the assertion convention (version pinned in `go.mod`).
- `moq` generates mocks via `//go:generate moq -out <name>_mock.go . <Interface>` directives, one per engine's narrow interfaces (`internal/consumer`, `internal/delayqueue`, `internal/invoke`, `internal/producer`, `internal/txchecker` each have their own `*_mock.go` files).
- See `options_test.go` for the `LOG_LEVEL` cases. This repo has no package-level mutable globals (`doc.go` states state is owned by `*Client`, not globals) and no `t.Cleanup`-based global-restore pattern to follow here.
- Two integration test files at root, `send_integration_test.go` and `invoke_integration_test.go`: both skip automatically under `testing.Short()` and also when Redis is unreachable at `127.0.0.1:6379` (`testRedisAddr` constant in `send_integration_test.go`).
