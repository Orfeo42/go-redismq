---
paths:
  - "internal/**/*.go"
  - "types.go"
  - "client.go"
---

# Two design decisions a newcomer will otherwise "fix" and break

1. **Type aliases in root, not new types.** `types.go` does `type Message = mqtype.Message` (and likewise for `Action`, `TransactionStatus`, `MQTopicEnum`, `IMessageListener`, `IMessageChecker`, `InvokeRequest = invoke.Request`, `InvokeResponse = invoke.Response`). Go forbids an exported root-package function from taking/returning a type from an `internal/` package it doesn't own the alias for — external hosts could not spell `internal/mqtype.Message`. The `=` alias makes `redismq.Message` and `mqtype.Message` the identical type, so every `internal/` function signature that mentions `*mqtype.Message` is directly usable at the root API. Turning any of these into a new defined type (`type Message mqtype.Message` or a hand-written struct) breaks every host importing `redismq.Message` — and it still compiles inside this module (internal call sites don't care), so `go build ./...` here will NOT catch the break; only downstream consumers would.
2. **Consumer-side interfaces break the Layer 2 import cycle.** Each engine declares the narrow interface(s) IT needs, not a shared one:
   - `internal/consumer.DelayScheduler` (`ScheduleDelay`) — satisfied structurally by `*delayqueue.Queue`.
   - `internal/delayqueue.Publisher` and `internal/invoke.Publisher` — each package declares its OWN `Publisher` interface (`Publish(ctx, *mqtype.Message) (bool, error)`), both satisfied structurally by `*producer.Producer`. Two identical-shaped interfaces, declared twice, deliberately — not shared, because sharing would require a common package either engine imports.
   - `internal/txchecker.TransactionCompleter` (`Commit`, `Rollback`) — satisfied structurally by `*producer.Producer`.
   - `internal/consumer.TransactionChecker` (`Run(ctx, topic)`) — satisfied structurally by `*txchecker.Checker`.
   - None of these engines import each other's packages to declare these interfaces; `client.go`'s `New()` is the only place concrete types from different engines meet, passed positionally into each engine's constructor.
   - Every engine also declares its own narrow `Redis` interface (2-7 methods — e.g. `producer.Redis` has 2, `consumer.Redis` has 7) instead of depending on `redis.Cmdable`. That narrowness is what makes each engine mockable with a small generated mock (`//go:generate moq -out redis_mock.go . Redis`) instead of a mock implementing the entire go-redis client surface.
