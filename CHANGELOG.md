## 0.2.1

- fix: shorten the pubspec `description` to the 60-180 characters pub.dev asks for,
  so the package gets the full file-conventions score

## 0.2.0

- feat: `BackoffPolicy` and `OfflineQueue(backoff:)` for exponential retry
  delays; `Mutation.retryAt` and `OfflineQueue.nextRetryAt`
- feat: dead-letter queue: dropped mutations are kept with `lastError` in
  `deadLetters`; `retryDeadLetter`, `discardDeadLetter`, `clearDeadLetters`
  and an optional `deadLetterStore`
- feat: `priority` and `dependsOn` on `enqueue`; a dependent of a
  dead-lettered mutation is dead-lettered too
- feat: `mergeKey` and `mergePayload` on `enqueue` merge duplicate pending
  mutations of an entity
- feat: `OfflineQueue.status` stream, `currentStatus()` and `dispose()`
- feat: `maxConcurrency` limits how many mutations are sent in parallel
- feat: `ttl` dead-letters mutations that waited too long
- feat: `conflictResolver` hook and `ConflictException` to resolve conflicts
  (e.g. HTTP 409) by returning the mutation to send instead
- feat: `startAutoFlush` scheduler with an interval and a trigger stream
- feat: `AppendLogMutationStore` (`io.dart`): append-only file store that
  writes only what changed, compacts atomically, ignores a torn last line and
  upgrades `JsonFileMutationStore` files
- perf: queue saves that pile up share one write, and
  `JsonFileMutationStore` batches concurrent saves into one atomic write
- All additions are optional; existing code and stored files keep working.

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
