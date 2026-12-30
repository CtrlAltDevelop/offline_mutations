# offline_mutations

<p align="center">
  <a href="https://ctrlaltdev.me/offline_mutations/">
    <img src="https://img.shields.io/badge/%E2%96%B6_LIVE_DEMO-Try_it_in_your_browser-0175C2?style=for-the-badge&logo=dart&logoColor=white&labelColor=0F172A" alt="Live demo: try it in your browser" height="44">
  </a>
</p>

In it you can switch a fake server offline, queue edits, and watch
them arrive in order.

[![pub package](https://img.shields.io/pub/v/offline_mutations.svg)](https://pub.dev/packages/offline_mutations)
[![pub points](https://img.shields.io/pub/points/offline_mutations)](https://pub.dev/packages/offline_mutations/score)
[![pub likes](https://img.shields.io/pub/likes/offline_mutations)](https://pub.dev/packages/offline_mutations/score)
[![CI](https://github.com/CtrlAltDevelop/offline_mutations/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/CtrlAltDevelop/offline_mutations/actions/workflows/ci.yml?query=branch%3Amain)
[![license: BSD-3-Clause](https://img.shields.io/badge/license-BSD--3--Clause-blue.svg)](https://github.com/CtrlAltDevelop/offline_mutations/blob/main/LICENSE)
[![live demo](https://img.shields.io/badge/demo-live-brightgreen)](https://ctrlaltdev.me/offline_mutations/)
[![Dart](https://img.shields.io/badge/Dart-%5E3.4-0175C2?logo=dart&logoColor=white)](https://dart.dev)
[![last commit](https://img.shields.io/github/last-commit/CtrlAltDevelop/offline_mutations/main)](https://github.com/CtrlAltDevelop/offline_mutations/commits/main)

A persistent outbox for writes made while offline, for Dart and Flutter.

Most offline queues are a bag of retryable tasks. This one understands
**ordering**: "create note 1" must reach the server before "rename note 1",
but "create note 2" should not wait for either.

> **Note**
>
> The queue does not detect connectivity, and connectivity is a poor signal
> anyway: being "online" does not mean your server is reachable. You decide
> when to call `flush()`; failures are retried on the next call.

## Features

- **Per-entity ordering.** Mutations with the same `entityKey` run strictly in
  order. A transient failure pauses only that entity.
- **Parallel across entities.** Different keys flush concurrently.
- **Idempotency keys.** Every mutation has an `id` to send as your
  `Idempotency-Key`, so a retry after a lost response is safe.
- **Survives restarts.** Pending mutations are stored and reloaded.
- **Bounded retries.** `maxAttempts`, or throw `PermanentFailure` for errors
  like HTTP 422 that can never succeed.
- **Exponential backoff.** `backoff: BackoffPolicy()` delays each retry
  (1s, 2s, 4s ... capped).
- **Dead-letter queue.** Dropped mutations are kept with their last error;
  inspect, retry or discard them.
- **Priority and dependencies.** `priority` reorders an entity's pending
  mutations; `dependsOn` waits for other mutations, even on other entities.
- **Merging.** `mergeKey` folds repeated edits ("rename note 1" ten times)
  into one pending mutation.
- **Status stream.** `queue.status` emits pending / dead-letter counts and
  whether a flush is running.
- **Batched writes.** Bursts of changes share one atomic file write.
- **Control.** `cancel`, `pause` / `resume`, per-mutation `events` and a
  `handlerTimeout`.
- **Following writes.** `waitFor`, `watchPending` and `stateOf`.
- **Editing the queue.** `update`, `retryNow`, `restore`,
  `discardDeadLetters`.
- **Helpers.** `startAutoRetry`, `MutationRouter`, `throwForStatus` and
  `StringMutationStore`.
- **No dependencies**, and no platform code.

## Platform support

| | Android | iOS | macOS | Web | Linux | Windows |
| --- | :-: | :-: | :-: | :-: | :-: | :-: |
| `OfflineQueue`, `InMemoryMutationStore`, `StringMutationStore` | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ |
| `JsonFileMutationStore`, `AppendLogMutationStore` | ✅ | ✅ | ✅ | ❌ | ✅ | ✅ |

On the web, give `StringMutationStore` a way to read and write a string, or
implement `MutationStore` on top of IndexedDB or similar. See [Storage](#storage).

## Requirements

- Dart `^3.4.0`
- Flutter is optional

## Installation

```bash
dart pub add offline_mutations
# or, in a Flutter app
flutter pub add offline_mutations
```

## Usage

```dart
import 'dart:io';

import 'package:offline_mutations/io.dart';
import 'package:offline_mutations/offline_mutations.dart';

final queue = OfflineQueue(
  store: JsonFileMutationStore(File('${dir.path}/outbox.json')),
  handler: (m) async {
    final res = await api.post(
      '/${m.type}',
      body: m.payload,
      headers: {'Idempotency-Key': m.id},
    );
    if (res.statusCode == 422) throw PermanentFailure(res.body);
    if (res.statusCode >= 500) throw Exception('server error');
  },
  onDropped: (m, error) => log('gave up on $m: $error'),
);

await queue.enqueue(type: 'notes/create', entityKey: 'note:1');
await queue.enqueue(
  type: 'notes/rename',
  entityKey: 'note:1',
  payload: {'title': 'Hello'},
);

await queue.flush(); // on app start, on reconnect, or from a timer
```

`flush()` is safe to call as often as you like. Overlapping calls share one run,
and mutations enqueued while it runs are picked up before it returns.

### Flush when the network comes back

With [`connectivity_plus`](https://pub.dev/packages/connectivity_plus):

```dart
Connectivity().onConnectivityChanged.listen((results) {
  if (!results.contains(ConnectivityResult.none)) {
    queue.flush().catchError((Object e) => log('flush failed: $e'));
  }
});
```

## How it works

```text
note:1   create ──▶ rename ──▶ delete      one at a time, in order
note:2   create ──▶ rename                 in parallel with note:1
note:3   create                            in parallel with both
```

What your `handler` does decides each mutation's fate:

| Handler | Result |
| --- | --- |
| returns normally | removed from the queue |
| throws `PermanentFailure` | dropped now, `onDropped` is called |
| throws any other `Exception` | stays queued, its entity waits for the next `flush()` |
| fails `maxAttempts` times | dropped, `onDropped` is called, the entity continues |

Dropped mutations (both cases) also land in `deadLetters`.

## Retries, dead letters, priority, merging, status

```dart
final queue = OfflineQueue(
  store: store,
  handler: handler,
  backoff: const BackoffPolicy(base: Duration(seconds: 2)), // 2s, 4s, 8s ...
  deadLetterStore: JsonFileMutationStore(File('${dir.path}/dead.json')),
);

// A failed mutation is skipped by flush() until its retryAt.
final next = await queue.nextRetryAt; // schedule your next flush() for then

// Higher priority first within an entity; dependsOn waits for other ids.
await queue.enqueue(type: 'notes/pin', entityKey: 'note:1', priority: 10);
final parent = await queue.enqueue(type: 'folders/create', entityKey: 'f:1');
await queue.enqueue(
  type: 'notes/create',
  entityKey: 'note:1',
  dependsOn: [parent.id],
);

// Repeated edits collapse into one pending mutation (last payload wins, or
// combine them with mergePayload). A mutation already being sent is not merged.
await queue.enqueue(
  type: 'notes/rename',
  entityKey: 'note:1',
  mergeKey: 'rename',
  payload: {'title': 'Hello'},
);

// Dropped mutations are kept for inspection.
for (final m in await queue.deadLetters) {
  log('${m.type}: ${m.lastError}');
}
await queue.retryDeadLetter(id); // back in the queue, attempts reset

queue.status.listen((s) => log('${s.pending} pending, ${s.deadLetters} dead'));
```

## Control and observation

```dart
final queue = OfflineQueue(
  store: store,
  handler: (m) async {
    final res = await api.send(m);
    // Honour Retry-After; counts as a failed attempt.
    if (res.statusCode == 429) throw RetryLater(res.retryAfter);
  },
  handlerTimeout: const Duration(seconds: 30), // a stuck send is retried
  backoff: const BackoffPolicy(jitter: 0.2), // up to 20% shorter, at random
  deadLetterLimit: 100, // keep the newest 100
);

// One save: all are stored, or none.
await queue.enqueueAll(const [
  MutationDraft(type: 'notes/create', entityKey: 'note:1'),
  MutationDraft(type: 'notes/create', entityKey: 'note:2'),
]);

await queue.cancel(entityKey: 'note:2'); // or cancel(id: ...)
queue.pause(); // no new sends until resume()
queue.resume();

queue.events.listen((e) => log('${e.type.name}: ${e.mutation}'));
final result = await queue.flushWithResult();
log('${result.sent} sent, ${result.failed} failed, ${result.dropped} dropped');

await queue.retryAllDeadLetters(where: (m) => m.type.startsWith('notes/'));
```

`cancel` also cancels the pending mutations that depend on a cancelled one, and
cannot stop one being sent. `handlerTimeout` cannot stop your handler either, so
the server may get the same id twice. Discarding a dead letter
(`discardDeadLetter`, `clearDeadLetters`, `deadLetterLimit`) dead-letters what
still depends on it.

A mutation that depends on a dead-lettered one is dead-lettered too. Priority
only reorders mutations of one entity, never across entities.

## Following your writes

```dart
final mutation = await queue.enqueue(type: 'notes/create', entityKey: 'n:1');
unawaited(queue.flush());
switch (await queue.waitFor(mutation.id)) { // does not flush by itself
  case MutationOutcome.sent:
    showSaved();
  case MutationOutcome.dropped:
    showRejected();
  case MutationOutcome.cancelled || MutationOutcome.notPending:
    break;
}

// The unsynced edits of one note, now and after every change.
queue.watchPending(entityKey: 'n:1').listen(showUnsynced);

// sending, waitingForDependency, waitingForEarlier, backingOff, paused, ready
final state = await queue.stateOf(mutation.id);
```

## Editing the queue

```dart
// Change a mutation that has not been sent; null if it is too late.
await queue.update(id, payload: {'title': 'New'}, priority: 5);

await queue.retryNow(); // "Retry" button: end every backoff
await queue.flush();

// Move a queue to another store, or bring back a backup.
await queue.restore(await oldStore.load());

await queue.discardDeadLetters((m) => m.createdAt.isBefore(lastWeek));
```

## Helpers

```dart
// Flush when a retry falls due, instead of polling. Fresh mutations still
// need flush() or startAutoFlush().
final retries = queue.startAutoRetry(onError: (e, _) => log('$e'));
await retries.stop();

// One handler per type.
final router = MutationRouter({
  'notes/create': (m) async {
    final res = await api.send(m);
    // 409 -> ConflictException, 429/503 + Retry-After -> RetryLater,
    // 422 -> PermanentFailure, 500 -> an ordinary retry.
    throwForStatus(res.statusCode, retryAfter: res.headers['retry-after']);
  },
});
final queue = OfflineQueue(store: store, handler: router.call);

// Any place that holds a string, on any platform.
final store = StringMutationStore(
  read: () async => prefs.getString('outbox'),
  write: (text) => prefs.setString('outbox', text),
);
```

## Storage

| Store | Import | Use |
| --- | --- | --- |
| `InMemoryMutationStore` | `offline_mutations.dart` | tests, in-session retries |
| `StringMutationStore` | `offline_mutations.dart` | web, `shared_preferences`, secure storage |
| `JsonFileMutationStore` | `io.dart` | mobile and desktop |
| `AppendLogMutationStore` | `io.dart` | large queues: appends only the changes, compacts atomically, reads `JsonFileMutationStore` files |

Implement `MutationStore` (`load` / `save`) to use Drift, Hive or anything
else:

```dart
class MyStore implements MutationStore {
  @override
  Future<List<Mutation>> load() async { /* read, then Mutation.fromJson */ }

  @override
  Future<void> save(List<Mutation> mutations) async { /* write toJson */ }
}
```

## Guarantees

- **At-least-once.** If a send succeeds but saving its removal fails, the
  mutation stays queued and is sent again. Always pass `Mutation.id` to your
  server as the idempotency key.
- **Disk errors surface.** `enqueue` and `flush` throw when the store fails,
  and memory is rolled back to what is on disk.
- **Corrupt queue files throw** a `FormatException` instead of being silently
  discarded. Catch it, move the file aside, and call the method again.
- Errors thrown by `onDropped` go to the zone's uncaught-error handler and
  never stop the queue.

## Limits

- The whole queue is rewritten on every change, which is fine for hundreds of
  mutations, not millions.
- There is no connectivity listener, and nothing runs on a timer unless you
  start it: `flush()` skips mutations still backing off, so call it again at
  `nextRetryAt` or use `startAutoRetry`.
- The queue still writes the whole list per save; bursts are batched, but the
  size of each write grows with the queue.

## Example app

Run it in your browser at the
[live demo](https://ctrlaltdev.me/offline_mutations/), or from
[`example/`](example). It is a Flutter app with three pages and a fake server
you can switch offline:

- **Notes:** an online/offline switch, a "server rejects" switch, and three
  notes with create / rename / delete buttons. You see what the server applied.
- **Queue:** pending mutations grouped by entity, in send order, with retry
  counts.
- **Log:** queued, sent, failed and dropped events as they happen.

Queue `create` then `rename` on one note and `create` on another while offline,
then go online: the first note's mutations arrive in order while the second
note flushes in parallel.

```bash
cd example && flutter run
```

## Contributing

Issues and pull requests are welcome. See [CONTRIBUTING.md](CONTRIBUTING.md).

## License

BSD 3-Clause. See [LICENSE](LICENSE).
