---
paths:
  - "internal/**/*.go"
  - "logger.go"
  - ".golangci.yml"
---

# The caller-skip invariant — the most dangerous thing to get wrong in this repo

- `internal/logging/logging.go:22` defines `const DirectCallerSkip = 2`. `(*Adapter).LogAttrs` (`internal/logging/adapter.go`) and `(*Bridge).LogAttrs` (`internal/logging/bridge.go`) both call `runtime.Callers(DirectCallerSkip, pcs[:])` to capture the `source` field (file:line) that ends up in the log record.
- This constant assumes every package calls the injected logger's `LogAttrs` method DIRECTLY at the logging call site — e.g. `c.log.LogAttrs(ctx, slog.LevelWarn, "...", attrs...)` as seen throughout `internal/consumer`, `internal/producer`, `internal/delayqueue`, `internal/invoke`, `internal/txchecker`.
- If any package added a local wrapper function (e.g. a package-private `logAttrs(ctx, level, msg, attrs...)` helper that itself calls `c.log.LogAttrs(...)`), that adds one stack frame between the real call site and the skip-count, and EVERY `source` field logged from that package would silently point at the wrapper's line instead of the actual call site. This would not fail any test unless a pin test for that package's `source` field exists and is kept passing — check for `source`-field assertions in `*_test.go` files (e.g. `internal/logging/adapter_test.go`, `internal/logging/bridge_test.go`) before adding any such wrapper, and do not introduce one without updating/adding the pin test.

## Logging conventions

- Static message strings only — every piece of variable data becomes an `slog.Attr`, never string-interpolated into the message (this is what `TestNoPrintfLogging` and `.golangci.yml`'s `sloglint: static-msg: true` both enforce).
- Attribute keys are `snake_case` (`sloglint: key-naming-case: snake`), e.g. `stream`, `consumer_group`, `message_id`, `reconsume_max`.
- The root-cause error is always keyed `cause` via `logattr.CauseAttr(err)`, never `error` — a host's own boundary log commonly uses `error` as its own field name, and a duplicate JSON key would shadow it. See README.md's logging section for the full attribute-key table.
- Never log at Debug level (no `LevelDebug` call sites exist in `internal/`; `getLogLevelFromEnv()` in `logger.go` maps `LOG_LEVEL=DEBUG` only for hosts that want it, the library itself doesn't emit at that level).
- Logging is always the injected logger's `LogAttrs` called directly at the site (`c.log.LogAttrs(ctx, level, "static message", attrs...)`) — never `fmt.Printf` or the standard `log` package inside library logic (the printf-style `Logger` interface exists only as a host-adapter fallback in `logger.go`/`internal/logging/adapter.go`, consumed through `AttrLogger`).
