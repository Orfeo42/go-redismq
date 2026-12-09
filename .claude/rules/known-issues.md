---
paths:
  - "internal/txchecker/txchecker.go"
  - "internal/consumer/consumer.go"
  - "internal/producer/producer.go"
  - "internal/logging/logging.go"
  - "internal/mqtype/message.go"
  - "internal/consumer/dispatch.go"
  - ".golangci.yml"
---

# Known issues (do not be surprised by these, do not silently "fix" them without being asked)

- There is no custom static-analysis tooling in this repo any more. `gocritic` was previously enabled in `.golangci.yml` with a single `ruleguard`-based check (`ruleguard/rules.go`) flagging double-logged errors; it could never run, because `rules.go` imports `github.com/quasilyte/go-ruleguard/dsl` and golangci-lint typechecks the rules file against the ROOT module's dependencies — a nested `ruleguard/go.mod` requiring the DSL is invisible to it, so `golangci-lint run` errored outright instead of reporting issues. Adding the DSL to the root `go.mod` would fix it but puts a lint-only dependency into every consumer's module graph, which this library does not accept. `gocritic`, `ruleguard/`, and the `.tools/droppederr` AST linter (dropped-root-error and `cause`/`error` key-collision checks) were all removed instead. The conventions they enforced — log the root cause once at the boundary, always key it `cause` — are now documented-only, enforced in review.
- Pre-existing discarded errors, left deliberately (not test-coverage gaps, don't "fix" them as drive-by cleanup):
  - `internal/txchecker/txchecker.go:119` and `:127` — `_, _ = c.completer.Rollback(...)` / `Commit(...)` results discarded.
  - `internal/txchecker/txchecker.go:158` — `value, _ := client.Get(ctx, messageId).Result()`.
  - `internal/consumer/consumer.go:244` — `groups, _ := client.XInfoGroups(ctx, queueName).Result()`.
  - `internal/producer/producer.go:225` — `streamMessageId, _ = client.XAdd(ctx, streamAddArgs).Result()` inside a `TxPipelined` closure.
  - `internal/logging/logging.go:75` — `f, _ := fs.Next()`.
- `Message.ReconsumeMax` (`internal/mqtype/message.go:25`) is never written into the serialized stream metadata: `ToStreamAddArgsValues` (message.go:92-122) builds a `messageMetaData` struct (message.go:31-39) that has a `ReconsumeMax` field but never assigns `message.ReconsumeMax` into it before marshaling. So a message's `ReconsumeMax` does not survive a publish→broker→consume round trip; it only has effect within the same process before publish (see `internal/consumer/dispatch.go:180`, `resumeTimesMax := max(40, message.ReconsumeMax)`).
