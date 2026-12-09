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
  - `internal/txchecker/txchecker.go`, `checkTransactionPrepareMessage` — `_, _ = c.completer.Rollback(...)` / `Commit(...)` results discarded (three call sites).
  - `internal/txchecker/txchecker.go`, `fetchTransactionPrepareMessagesForChecker` — `value, _ := client.Get(ctx, messageId).Result()`.
  - `internal/consumer/consumer.go`, `tryCreateGroup` — `groups, _ := client.XInfoGroups(ctx, queueName).Result()`.
  - `internal/producer/producer.go`, `Producer.Commit` — `streamMessageId, _ = client.XAdd(ctx, streamAddArgs).Result()` inside a `TxPipelined` closure.
  - `internal/logging/logging.go`, `Handler.Handle` — `f, _ := fs.Next()`.
- `Message.ReconsumeMax` (the `Message` struct in `internal/mqtype/message.go`) is never written into the serialized stream metadata: `(*Message).ToStreamAddArgsValues` (`internal/mqtype/message.go`) builds a `messageMetaData` struct that has a `ReconsumeMax` field but never assigns `message.ReconsumeMax` into it before marshaling. So a message's `ReconsumeMax` does not survive a publish→broker→consume round trip; it only has effect within the same process before publish (see `pushTaskToResumeLater` in `internal/consumer/dispatch.go`, `resumeTimesMax := max(40, message.ReconsumeMax)`).
