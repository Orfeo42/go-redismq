---
paths:
  - "internal/**/*.go"
  - "client.go"
  - "logger.go"
  - ".golangci.yml"
---

# Logging conventions

The caller-skip invariant (no wrapper around `LogAttrs`) is in `CLAUDE.md`.

- Static message strings only — every piece of variable data becomes an `slog.Attr`, never string-interpolated into the message (this is what `TestNoPrintfLogging` and `.golangci.yml`'s `sloglint: static-msg: true` both enforce).
- Attribute keys are `snake_case` (`sloglint: key-naming-case: snake`), e.g. `stream`, `consumer_group`, `message_id`, `reconsume_max`.
- The root-cause error is always keyed `cause` via `logattr.CauseAttr(err)`, never `error` — a host's own boundary log commonly uses `error` as its own field name, and a duplicate JSON key would shadow it. See README.md's logging section for the full attribute-key table.
- Never log at Debug level (no `LevelDebug` call sites exist in `internal/`; `getLogLevelFromEnv()` in `logger.go` maps `LOG_LEVEL=DEBUG` only for hosts that want it, the library itself doesn't emit at that level).
- Logging is always the injected logger's `LogAttrs` called directly at the site (`c.log.LogAttrs(ctx, level, "static message", attrs...)`) — never `fmt.Printf` or the standard `log` package inside library logic (the printf-style `Logger` interface exists only as a host-adapter fallback in `logger.go`/`internal/logging/adapter.go`, consumed through `AttrLogger`).
