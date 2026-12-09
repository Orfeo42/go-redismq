---
paths:
  - "**/*_test.go"
  - "**/*_mock.go"
  - "justfile"
---

# Testing

- `testify` (`require`/`assert`) is the assertion convention (`go.mod`: `github.com/stretchr/testify v1.11.1`).
- `moq` generates mocks via `//go:generate moq -out <name>_mock.go . <Interface>:<Mock>` directives, one per engine's narrow interfaces (`internal/consumer`, `internal/delayqueue`, `internal/invoke`, `internal/producer`, `internal/txchecker` each have their own `*_mock.go` files).
- `t.Run` subtests, one per case, no table-driven slices of input/expected structs.
- Tests that need to vary an env var use `t.Setenv` (auto-restoring) — see `options_test.go` for `LOG_LEVEL` cases. This repo has no package-level mutable globals (`doc.go` states state is owned by `*Client`, not globals), so there is no `t.Cleanup`-based global-restore pattern to follow here.
- Two integration test files at root, `send_integration_test.go` and `invoke_integration_test.go`: both skip automatically under `testing.Short()` and also when Redis is unreachable at `127.0.0.1:6379` (`testRedisAddr` constant, `send_integration_test.go:16`).
