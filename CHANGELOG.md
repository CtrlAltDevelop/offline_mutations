## 0.4.0 - 2026-12-30

- feat: `waitFor(id)` completes with how a mutation left the queue
- feat: `watchPending` streams the pending mutations, optionally of one entity
- feat: `stateOf(id)` says why a mutation is or is not being sent
- feat: `update` changes a pending mutation's payload or priority
- feat: `retryNow` ends backoff waits
- feat: `restore` puts stored or exported mutations back unchanged
- feat: `discardDeadLetters` discards the dead letters matching a test
- feat: `startAutoRetry` flushes when a retry falls due
- feat: `MutationRouter`, one handler per mutation type
- feat: `throwForStatus` turns an HTTP status and `Retry-After` into the right
  failure
- feat: `StringMutationStore` stores the queue in any string (works on web)
- feat: `Mutation.copyWith(dependsOn:)`
- perf: `enqueueAll` is linear instead of quadratic (20,000 mutations: about
  1 s to under 0.1 s)
- perf: `AppendLogMutationStore` parses each live mutation once on load and no
  longer re-encodes everything on the first save (20,000 flat mutations: load
  about 20% faster, first save about 40 ms to under 10 ms)
- fix: a `ConflictResolver` returning a different id made the flush resend the
  old mutation forever
- fix: a merge dropped the `dependsOn` of the newer mutation
- fix: a mutation could be merged into one that was expiring, and be lost with
  it
- fix: what depended on a dead-lettered id that was enqueued again was dropped
- fix: `JsonFileMutationStore` could write the same temp file twice at once
- fix: `AppendLogMutationStore` could not load a log torn inside a multi-byte
  character
- fix: invalid UTF-8 and wrongly typed fields now throw `FormatException`, as
  documented, instead of `FileSystemException` or `TypeError`
- fix: errors of an auto-flush `trigger` stream now reach `onError`

Behaviour changes:

- Sending a mutation removes a dead letter with the same id.

## 0.3.1

No change to the package's API or behaviour.

- Search engines: canonical URL, clearer title, description and introduction on the published web page.
- CI: updated the GitHub Actions versions used by the workflows.

## 0.3.0

- Lowered the minimum Dart SDK from 3.12 to 3.4.
- feat: `cancel` pending mutations by id or entity
- feat: `pause`, `resume`, `isPaused` and `QueueStatus.isPaused`
- feat: `events` stream of `QueueEvent`s
- feat: `flushWithResult()` returns a `FlushResult`; `flush()` is unchanged
- feat: `enqueueAll` with `MutationDraft` adds several mutations with one save
- feat: `handlerTimeout` turns a stuck send into a retryable failure
- feat: `BackoffPolicy(jitter:)`
- feat: `RetryLater(delay)` sets the retry time, e.g. from `Retry-After`
- feat: `retryAllDeadLetters`, with an optional filter
- feat: `deadLetterLimit` keeps only the newest dead letters
- perf: flushing many entities no longer adds a listener to every running send
  on each wake-up
- perf: `AppendLogMutationStore` re-encodes only new or changed mutations (flat
  payloads)
- fix: `AppendLogMutationStore.compact()` before `load()` erased the file
- fix: a failed dead-letter save lost the mutation; it now stays queued, and
  `onDropped` is not called for it
- fix: a change whose save failed could be written by a later save

Behaviour changes:

- A mutation enqueued during a flush (for example by the handler) is now sent
  by that flush, as documented, without another `flush()` call.
- `discardDeadLetter` and `clearDeadLetters` now dead-letter the pending
  mutations that depend on the discarded ones instead of letting them be sent.
- The dead letter is saved before the mutation is removed from the queue.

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
