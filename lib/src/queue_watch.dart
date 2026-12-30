import 'dart:async';

import 'mutation.dart';
import 'offline_queue.dart';
import 'queue_types.dart';

/// How a mutation left the queue; see `OfflineQueue.waitFor`.
enum MutationOutcome {
  /// The handler accepted it.
  sent,

  /// It is in the dead letters.
  dropped,

  /// It was removed by `OfflineQueue.cancel`.
  cancelled,

  /// It was not pending or dead-lettered when asked: sent or cancelled
  /// earlier, or never enqueued.
  notPending,
}

/// Following particular mutations of an [OfflineQueue].
extension OfflineQueueWatching on OfflineQueue {
  /// Completes when the mutation [id] leaves the queue, so a screen can await
  /// its own write. It does not flush. Completes with a [StateError] if the
  /// queue is disposed first.
  Future<MutationOutcome> waitFor(String id) {
    final done = Completer<MutationOutcome>();
    late final StreamSubscription<QueueEvent> subscription;
    void finish(MutationOutcome outcome) {
      if (done.isCompleted) return;
      done.complete(outcome);
      subscription.cancel();
    }

    void fail(Object error, StackTrace stackTrace) {
      if (done.isCompleted) return;
      done.completeError(error, stackTrace);
      subscription.cancel();
    }

    // Listens first, so nothing is missed while the queue loads.
    subscription = events.listen(
      (event) {
        if (event.mutation.id != id) return;
        switch (event.type) {
          case QueueEventType.sent:
            finish(MutationOutcome.sent);
          case QueueEventType.dropped:
            finish(MutationOutcome.dropped);
          case QueueEventType.cancelled:
            finish(MutationOutcome.cancelled);
          case QueueEventType.enqueued ||
                QueueEventType.merged ||
                QueueEventType.failed ||
                QueueEventType.revived:
        }
      },
      onDone: () =>
          fail(StateError('The queue was disposed'), StackTrace.current),
    );

    Future<void> check() async {
      if ((await pending).any((m) => m.id == id)) return;
      // Lets the event of a removal that is still being saved arrive.
      await Future<void>.delayed(Duration.zero);
      if (done.isCompleted) return;
      final dead = (await deadLetters).any((m) => m.id == id);
      finish(dead ? MutationOutcome.dropped : MutationOutcome.notPending);
    }

    check().catchError(fail);
    return done.future;
  }

  /// The pending mutations (of [entityKey], if given) now and after every
  /// change to them: what a list of unsynced edits needs. Each listener gets
  /// its own stream; it closes when the queue is disposed.
  Stream<List<Mutation>> watchPending({String? entityKey}) {
    late final StreamController<List<Mutation>> out;
    StreamSubscription<QueueStatus>? subscription;
    List<Mutation>? last;

    Future<void> push() async {
      final items = [
        for (final m in await pending)
          if (entityKey == null || m.entityKey == entityKey) m,
      ];
      final previous = last;
      if (out.isClosed || (previous != null && _same(previous, items))) return;
      last = items;
      out.add(List.unmodifiable(items));
    }

    // A failed load is reported; the next change tries again.
    void refresh() => unawaited(
          push().catchError((Object error, StackTrace stackTrace) {
            if (!out.isClosed) out.addError(error, stackTrace);
          }),
        );

    out = StreamController<List<Mutation>>(
      onListen: () {
        subscription = status.listen((_) => refresh(), onDone: out.close);
        refresh();
      },
      onCancel: () => subscription?.cancel(),
    );
    return out.stream;
  }
}

bool _same(List<Mutation> a, List<Mutation> b) {
  if (a.length != b.length) return false;
  for (var i = 0; i < a.length; i++) {
    if (!identical(a[i], b[i])) return false;
  }
  return true;
}
