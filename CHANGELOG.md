## 0.1.0

- feat: `OfflineQueue`, a persistent outbox with per-entity ordering and
  parallel flushing across entities
- feat: every mutation carries an `id` to use as an idempotency key, and
  `enqueue` ignores an id that is already pending
- feat: `maxAttempts`, `PermanentFailure` and `onDropped` to give up on
  mutations that can never succeed
- feat: `flush()` shares one run between overlapping calls and also sends
  mutations enqueued while it runs
- feat: `MutationStore` interface with `InMemoryMutationStore` and
  `JsonFileMutationStore` (`package:offline_mutations/io.dart`)
- docs: Flutter example app with Notes, Queue and Log pages
