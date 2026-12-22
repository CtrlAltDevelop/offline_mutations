import 'dart:async';

import 'auto_flush.dart';
import 'mutation.dart';
import 'mutation_store.dart';

/// Sends one mutation to your backend. Throw to signal failure:
/// [PermanentFailure] drops the mutation, any other [Exception] retries it.
typedef MutationHandler = Future<void> Function(Mutation mutation);

/// Called when a mutation is given up on, with the error that caused it.
typedef DroppedCallback = void Function(Mutation mutation, Object error);

/// Combines the old and the new payload when a mutation is merged.
typedef PayloadMerger =
    Map<String, Object?> Function(
      Map<String, Object?> existing,
      Map<String, Object?> incoming,
    );

/// Decides what to do with a mutation the server rejected with a
/// [ConflictException]: return the mutation to send instead (keep its `id`;
/// usually `mutation.copyWith(payload: ...)`), or null to give up on it.
typedef ConflictResolver =
    FutureOr<Mutation?> Function(Mutation mutation, ConflictException conflict);

/// A persistent, ordered outbox for writes made while offline.
///
/// * Mutations sharing an `entityKey` run strictly in order; a transient
///   failure pauses that entity's chain until the next [flush].
/// * Different entities flush in parallel.
/// * With a [backoff] policy a failed mutation is not retried before its
///   `retryAt`; without one every [flush] retries.
/// * Retry timing is up to you: call [flush] when connectivity returns, on
///   app start, or from a timer (see [nextRetryAt]).
// ponytail: no built-in timer or connectivity listener. Add a
// `flushOn(Stream<bool>)` helper if callers keep re-implementing it.
class OfflineQueue {
  /// Creates a queue backed by [store] that sends mutations through
  /// [handler]. A mutation is dropped after [maxAttempts] failed sends;
  /// [onDropped] hears about every drop. Pass `idGenerator` to control the
  /// ids (idempotency keys) given to mutations.
  ///
  /// Dropped mutations are kept in [deadLetters], persisted in
  /// [deadLetterStore] (in memory by default). [backoff] spaces out retries.
  /// [clock] replaces `DateTime.now()`, mainly for tests.
  OfflineQueue({
    required this.store,
    required this.handler,
    this.maxAttempts = 5,
    this.onDropped,
    this._idGenerator,
    this.backoff,
    this.maxConcurrency,
    this.ttl,
    this.conflictResolver,
    MutationStore? deadLetterStore,
    DateTime Function()? clock,
  }) : _deadStore = deadLetterStore ?? InMemoryMutationStore(),
       _clock = clock ?? _utcNow,
       assert(maxAttempts > 0, 'maxAttempts must be positive'),
       assert(
         maxConcurrency == null || maxConcurrency > 0,
         'maxConcurrency must be positive',
       );

  /// Where pending mutations are persisted.
  final MutationStore store;

  /// Sends one mutation to the backend.
  final MutationHandler handler;

  /// Failed sends after which a mutation is dropped.
  final int maxAttempts;

  /// Called whenever a mutation is given up on.
  final DroppedCallback? onDropped;

  /// Spacing between retries of a failing mutation, or null to retry on every
  /// [flush].
  final BackoffPolicy? backoff;

  /// Most mutations sent at the same time across all entities, or null for
  /// no limit.
  final int? maxConcurrency;

  /// How long a mutation may wait (counted from its `createdAt`). An older
  /// one is dead-lettered instead of sent. Null means mutations never expire.
  final Duration? ttl;

  /// Called when the handler throws [ConflictException]. Each resolution
  /// counts as a failed attempt, so [maxAttempts] still ends endless
  /// conflicts. Without it a conflict is an ordinary retryable failure.
  final ConflictResolver? conflictResolver;
  final String Function()? _idGenerator;
  final MutationStore _deadStore;
  final DateTime Function() _clock;

  static DateTime _utcNow() => DateTime.now().toUtc();

  List<Mutation> _items = const [];
  List<Mutation> _persisted = const [];
  List<Mutation> _dead = const [];
  Future<void>? _loaded;
  Future<void> _saves = Future.value();
  Future<void>? _scheduledSave;
  Future<void> _deadSaves = Future.value();
  Future<void>? _flushing;
  bool _isFlushing = false;
  bool _rerun = false;
  int _idCounter = 0;
  final _sending = <String>{};
  StreamController<QueueStatus>? _statusController;

  /// Live view of the queue: emits after every change and when a flush
  /// starts or ends. A broadcast stream; listen before the changes you want
  /// to see.
  Stream<QueueStatus> get status =>
      (_statusController ??= StreamController<QueueStatus>.broadcast()).stream;

  /// The queue's state right now.
  Future<QueueStatus> currentStatus() async {
    await _ensureLoaded();
    return _snapshot();
  }

  /// Stops the [status] stream. The queue itself stays usable.
  Future<void> dispose() async {
    final controller = _statusController;
    _statusController = null;
    await controller?.close();
  }

  QueueStatus _snapshot() => QueueStatus(
    pending: _items.length,
    deadLetters: _dead.length,
    isFlushing: _isFlushing,
    nextRetryAt: _earliestRetry(),
  );

  DateTime? _earliestRetry() {
    DateTime? earliest;
    for (final m in _items) {
      final at = m.retryAt;
      if (at != null && (earliest == null || at.isBefore(earliest))) {
        earliest = at;
      }
    }
    return earliest;
  }

  void _emit() {
    final controller = _statusController;
    if (controller != null && controller.hasListener) {
      controller.add(_snapshot());
    }
  }

  /// When the earliest backed-off mutation may be retried, or null.
  Future<DateTime?> get nextRetryAt async {
    await _ensureLoaded();
    return _earliestRetry();
  }

  /// Mutations that were dropped, oldest first, each with its `lastError`.
  Future<List<Mutation>> get deadLetters async {
    await _ensureLoaded();
    return List.unmodifiable(_dead);
  }

  /// Moves a dead letter back to the queue with a fresh attempt count.
  /// Returns false if no dead letter has [id].
  Future<bool> retryDeadLetter(String id) async {
    await _ensureLoaded();
    final index = _dead.indexWhere((m) => m.id == id);
    if (index < 0) return false;
    final revived = _dead[index].copyWith(attempts: 0, clearRetryAt: true);
    if (!_items.any((m) => m.id == id)) await _commit([..._items, revived]);
    await _commitDead(
      (dead) => [
        for (final m in dead)
          if (m.id != id) m,
      ],
    );
    return true;
  }

  /// Forgets the dead letter [id]. Returns false if there is none.
  Future<bool> discardDeadLetter(String id) async {
    await _ensureLoaded();
    if (!_dead.any((m) => m.id == id)) return false;
    await _commitDead(
      (dead) => [
        for (final m in dead)
          if (m.id != id) m,
      ],
    );
    return true;
  }

  /// Forgets every dead letter.
  Future<void> clearDeadLetters() async {
    await _ensureLoaded();
    await _commitDead((_) => const []);
  }

  /// Snapshot of everything still waiting to be sent.
  Future<List<Mutation>> get pending async {
    await _ensureLoaded();
    return List.unmodifiable(_items);
  }

  /// Adds a mutation. If a pending mutation already has [id], nothing is
  /// added and the existing one is returned.
  ///
  /// [priority]: higher goes first among the pending mutations of the same
  /// entity. [dependsOn]: ids that must have been sent first (ids that are
  /// not pending count as done; if one is dead-lettered this mutation is too).
  ///
  /// [mergeKey]: if a pending mutation of the same entity has the same key
  /// and is not being sent right now, it is updated instead of adding a new
  /// one: it keeps its id and position and takes the new [payload] (or
  /// whatever [mergePayload] makes of the old and new payload).
  Future<Mutation> enqueue({
    required String type,
    required String entityKey,
    Map<String, Object?> payload = const {},
    String? id,
    int priority = 0,
    List<String> dependsOn = const [],
    String? mergeKey,
    PayloadMerger? mergePayload,
  }) async {
    await _ensureLoaded();
    final mutationId = id ?? (_idGenerator?.call() ?? _newId());
    for (final existing in _items) {
      if (existing.id == mutationId) return existing;
    }
    if (mergeKey != null) {
      final index = _items.indexWhere(
        (m) =>
            m.entityKey == entityKey &&
            m.mergeKey == mergeKey &&
            !_sending.contains(m.id),
      );
      if (index >= 0) {
        final old = _items[index];
        final merged = old.copyWith(
          payload: mergePayload?.call(old.payload, payload) ?? payload,
          priority: priority > old.priority ? priority : old.priority,
          attempts: 0,
          clearRetryAt: true,
        );
        await _commit([..._items]..[index] = merged);
        return merged;
      }
    }
    final mutation = Mutation(
      id: mutationId,
      entityKey: entityKey,
      type: type,
      payload: payload,
      priority: priority,
      dependsOn: dependsOn,
      mergeKey: mergeKey,
      createdAt: _clock(),
    );
    await _commit([..._items, mutation]);
    return mutation;
  }

  /// Tries to send everything pending, including mutations enqueued while a
  /// flush is already running (the running flush loops once more for them).
  /// Overlapping calls share one run. An entity whose mutation failed during
  /// that run is not retried again until the next [flush] after it ends.
  ///
  /// Throws if the [store] fails to load or save. A mutation whose removal
  /// could not be saved stays queued and will be sent again, so servers must
  /// honour [Mutation.id] as an idempotency key.
  Future<void> flush() {
    final running = _flushing;
    if (running != null) {
      _rerun = true;
      return running;
    }
    return _flushing = _flushLoop();
  }

  /// Calls [flush] every [interval] and/or whenever [trigger] emits (for
  /// example a connectivity stream filtered to "online"). Needs at least one
  /// of them. Flush errors go to [onError], or to the zone's uncaught-error
  /// handler. Call `stop()` on the result to end the schedule.
  AutoFlush startAutoFlush({
    Duration? interval,
    Stream<Object?>? trigger,
    void Function(Object error, StackTrace stackTrace)? onError,
  }) =>
      AutoFlush(flush, interval: interval, trigger: trigger, onError: onError);

  Future<void> _flushLoop() async {
    final blocked = <String>{};
    _isFlushing = true;
    _emit();
    try {
      do {
        _rerun = false;
        await _runFlush(blocked);
      } while (_rerun);
    } finally {
      _flushing = null;
      _isFlushing = false;
      _emit();
    }
  }

  /// Starts every mutation that may run now (one per entity at a time) and
  /// re-checks whenever some finish, until nothing can start or run.
  Future<void> _runFlush(Set<String> blocked) async {
    await _ensureLoaded();
    // Mutations enqueued during this round wait for the next one.
    final roundIds = {for (final m in _items) m.id};
    final running = <String>{};
    // One signal per wake-up: `Future.any` over the running sends would add a
    // listener to each of them every time, which is quadratic.
    Completer<void>? finished;
    Object? failure;
    StackTrace? failureTrace;
    while (true) {
      final room = (maxConcurrency ?? 1 << 30) - running.length;
      if (failure == null && room > 0) {
        for (final job in _readyJobs(roundIds, blocked, running).take(room)) {
          running.add(job.entityKey);
          unawaited(
            job
                .run(blocked)
                .catchError((Object error, StackTrace trace) {
                  failure ??= error;
                  failureTrace ??= trace;
                })
                .whenComplete(() {
                  running.remove(job.entityKey);
                  final signal = finished;
                  finished = null;
                  signal?.complete();
                }),
          );
        }
      }
      if (running.isEmpty) break;
      await (finished = Completer<void>()).future;
    }
    final error = failure;
    if (error != null) Error.throwWithStackTrace(error, failureTrace!);
  }

  List<_Job> _readyJobs(
    Set<String> roundIds,
    Set<String> blocked,
    Set<String> busy,
  ) {
    final now = _clock();
    // Built only if some mutation has dependencies.
    late final entityOf = {for (final m in _items) m.id: m.entityKey};
    late final deadIds = {for (final m in _dead) m.id};
    final best = <String, Mutation>{};
    for (final m in _items) {
      if (!roundIds.contains(m.id)) continue;
      if (blocked.contains(m.entityKey) || busy.contains(m.entityKey)) continue;
      // A same-entity dependency must go first whatever the priorities say.
      final waitsOnSibling = m.dependsOn.any(
        (d) => d != m.id && entityOf[d] == m.entityKey,
      );
      if (waitsOnSibling) continue;
      final current = best[m.entityKey];
      if (current == null || m.priority > current.priority) {
        best[m.entityKey] = m;
      }
    }
    final jobs = <_Job>[];
    for (final m in best.values) {
      final deadDependency = m.dependsOn.isEmpty
          ? null
          : m.dependsOn.where((d) => deadIds.contains(d)).firstOrNull;
      if (deadDependency != null) {
        jobs.add(
          _Job(
            m.entityKey,
            (_) => _drop(
              m,
              PermanentFailure('dependency $deadDependency was dead-lettered'),
            ),
          ),
        );
        continue;
      }
      if (m.dependsOn.any((d) => d != m.id && entityOf.containsKey(d))) {
        continue;
      }
      final lifetime = ttl;
      if (lifetime != null && !now.isBefore(m.createdAt.add(lifetime))) {
        jobs.add(
          _Job(m.entityKey, (_) => _drop(m, PermanentFailure('expired'))),
        );
        continue;
      }
      final retryAt = m.retryAt;
      if (retryAt != null && retryAt.isAfter(now)) continue;
      jobs.add(_Job(m.entityKey, (blocked) => _send(m, blocked)));
    }
    return jobs;
  }

  Future<void> _send(Mutation mutation, Set<String> blocked) async {
    _sending.add(mutation.id);
    try {
      try {
        await handler(mutation);
      } on PermanentFailure catch (error) {
        await _drop(mutation, error);
        return;
      } on Exception catch (error) {
        if (error is ConflictException && conflictResolver != null) {
          await _resolveConflict(mutation, error, blocked);
        } else {
          await _handleFailure(mutation, error, blocked);
        }
        return;
      }
      await _remove(mutation.id);
    } finally {
      _sending.remove(mutation.id);
    }
  }

  Future<void> _resolveConflict(
    Mutation mutation,
    ConflictException conflict,
    Set<String> blocked,
  ) async {
    final Mutation? resolved;
    try {
      resolved = await conflictResolver!(mutation, conflict);
    } on Exception catch (error) {
      await _handleFailure(mutation, error, blocked);
      return;
    }
    if (resolved == null) {
      await _drop(mutation, conflict);
      return;
    }
    final attempts = mutation.attempts + 1;
    final next = resolved.copyWith(
      attempts: attempts,
      lastError: '$conflict',
      clearRetryAt: true,
    );
    if (attempts >= maxAttempts) {
      await _drop(next, conflict);
      return;
    }
    await _commit([for (final m in _items) m.id == next.id ? next : m]);
  }

  Future<void> _handleFailure(
    Mutation mutation,
    Exception error,
    Set<String> blocked,
  ) async {
    final policy = backoff;
    final attempts = mutation.attempts + 1;
    final failed = mutation.copyWith(
      attempts: attempts,
      lastError: '$error',
      retryAt: policy == null ? null : _clock().add(policy.delayFor(attempts)),
      clearRetryAt: policy == null,
    );
    if (attempts >= maxAttempts) {
      await _drop(failed, error);
      return;
    }
    blocked.add(mutation.entityKey); // keep order: later ones wait
    await _commit([for (final m in _items) m.id == failed.id ? failed : m]);
  }

  /// Moves [mutation] to the dead letters and reports it, even if saving
  /// fails.
  Future<void> _drop(Mutation mutation, Object error) async {
    final dead = mutation.copyWith(lastError: '$error', clearRetryAt: true);
    try {
      await _remove(mutation.id);
      await _commitDead(
        (letters) => [
          for (final m in letters)
            if (m.id != dead.id) m,
          dead,
        ],
      );
    } finally {
      _notifyDropped(mutation, error);
    }
  }

  /// A bug in the caller's callback must not stop the queue; it is reported
  /// to the current zone's uncaught-error handler instead.
  void _notifyDropped(Mutation mutation, Object error) {
    try {
      onDropped?.call(mutation, error);
    } on Object catch (callbackError, stackTrace) {
      Zone.current.handleUncaughtError(callbackError, stackTrace);
    }
  }

  Future<void> _remove(String id) => _commit([
    for (final m in _items)
      if (m.id != id) m,
  ]);

  /// Loads once; a failed load is forgotten so the next call tries again.
  Future<void> _ensureLoaded() =>
      _loaded ??= _load().catchError((Object error, StackTrace stackTrace) {
        _loaded = null;
        Error.throwWithStackTrace(error, stackTrace);
      });

  Future<void> _load() async {
    final items = await store.load();
    final dead = await _deadStore.load();
    _items = items;
    _persisted = items;
    _dead = dead;
  }

  /// Swaps the in-memory list at once, then persists it. Commits made while
  /// a save is waiting to start share one write of the newest list. If the
  /// save fails and nothing else changed the list meanwhile, memory goes back
  /// to what was last saved. Saves hit the store one at a time, in order, and
  /// a failed one does not block later ones.
  Future<void> _commit(List<Mutation> next) async {
    _items = next;
    _emit();
    final save = _scheduledSave ??= _saves.then((_) {
      _scheduledSave = null;
      final snapshot = _items;
      return store.save(snapshot).then((_) {
        _persisted = snapshot;
      });
    });
    _saves = save.then((_) {}, onError: (Object _) {});
    try {
      await save;
    } on Object {
      if (identical(_items, next)) _items = _persisted;
      _emit();
      rethrow;
    }
  }

  /// Same as [_commit] for the dead letters, without batching.
  Future<void> _commitDead(
    List<Mutation> Function(List<Mutation> current) change,
  ) async {
    final previous = _dead;
    final next = change(previous);
    _dead = next;
    _emit();
    final save = _deadSaves.then((_) => _deadStore.save(next));
    _deadSaves = save.then((_) {}, onError: (Object _) {});
    try {
      await save;
    } on Object {
      if (identical(_dead, next)) _dead = previous;
      _emit();
      rethrow;
    }
  }

  String _newId() =>
      '${DateTime.now().microsecondsSinceEpoch.toRadixString(36)}'
      '-${(_idCounter++).toRadixString(36)}';
}

final class _Job {
  const _Job(this.entityKey, this.run);

  final String entityKey;
  final Future<void> Function(Set<String> blocked) run;
}
