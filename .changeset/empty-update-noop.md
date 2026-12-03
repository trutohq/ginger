---
'@truto/ginger': patch
---

`update` with nothing to set no longer fails in SQLite.

An empty body, or one whose keys are all stripped by `updateSchema`, on a service with no `timestamps.updatedAt`, built `UPDATE "t" SET  WHERE ...`, which D1 and SQLite reject with `near "WHERE": syntax error`, so a no-op PATCH answered a 500. `update` now skips the UPDATE and returns the existing record, read back with the same `include`, `select` and secret handling as any other update. `update` was the only caller of `buildUpdate`.
