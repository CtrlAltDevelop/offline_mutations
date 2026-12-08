## 0.1.2

- Licensed under BSD-3-Clause. No change to the public API.

## 0.1.1

- fix: the example app's web page now has its own title, description and
  manifest names instead of the Flutter template's
- ci: publish to pub.dev from a version tag with automated publishing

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
