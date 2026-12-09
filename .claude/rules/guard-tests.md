---
paths:
  - "**/*.go"
  - "guard_test.go"
  - ".golangci.yml"
---

# `guard_test.go` invariants (root, enforced repo-wide including `internal/`)

Four `testing.T` checks over every non-generated, non-`_test.go` `.go` file under the module root (walk skips `.git`):

- `TestNoPrintfLogging` — no `logger.Debugf(`, `logger.Infof(`, `logger.Warnf(`, `logger.Errorf(` outside `logger.go`. The exemption is matched by `filepath.Base(file) == "logger.go"` (see `isLoggerFallbackFile` in `guard_test.go`) — matched by BASENAME, so any file anywhere in the tree named exactly `logger.go` is exempt, not just the root one.
- `TestNoContextBackground` — no `context.Background()` anywhere.
- `TestNoInitFunc` — no `func init()` anywhere.
- `TestNoPanic` — no `panic(` anywhere.
- `.golangci.yml`'s `sloglint` exclusion (`path: "(^|/)logger\\.go$"` in `linters.exclusions.rules`) matches the same basename pattern as the guard test's exemption. Renaming `logger.go` to anything else would silently make BOTH the printf-logging guard test and the sloglint exclusion stop matching it — the file would then have to conform to structured-logging rules it's deliberately exempt from (it's the fallback path for hosts that only implement the printf-style `Logger` interface, not `AttrLogger`).
