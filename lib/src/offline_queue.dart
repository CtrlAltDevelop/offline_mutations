import 'dart:async';

import 'auto_flush.dart';
import 'journal.dart';
import 'mutation.dart';
import 'mutation_store.dart';
import 'queue_types.dart';

part 'auto_retry.dart';
part 'queue_editing.dart';

/// Sends one mutation to your backend. Throw to signal failure:
/// [PermanentFailure] drops the mutation, any other [Exception] retries it.
typedef MutationHandler = Future<void> Function(Mutation mutation);

/// Called when a mutation is given up on, with the error that caused it.
typedef DroppedCallback = void Function(Mutation mutation, Object error);

/// Decides what to do with a mutation the server rejected with a
/// [ConflictException]: return the mutation to send instead (keep its `id`;
/// usually `mutation.copyWith(payload: ...)`), or null to give up on it.
typedef ConflictResolver = FutureOr<Mutation?> Function(
    Mutation mutation, ConflictException conflict);

/// A persistent, ordered outbox for writes made while offline.
///
/// * Mutations sharing an `entityKey` run strictly in order; a transient
///   failure pauses that entity's chain until the next [flush].
/// * Different entities flush in parallel.
/// * With a [backoff] policy a failed mutation is not retried before its
///   `retryAt`; without one every [flush] retries, unless the handler threw
///   [RetryLater].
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
  ///
  /// [handlerTimeout] turns a send that takes longer into a retryable failure.
  /// [deadLetterLimit] keeps only the newest dead letters.
  OfflineQueue({
    required this.store,
    required this.handler,
    this.maxAttempts = 5,
    this.onDropped,
    String Function()? idGenerator,
    this.backoff,
    this.maxConcurrency,
    this.ttl,
    this.conflictResolver,
    this.handlerTimeout,
    this.deadLetterLimit,
    MutationStore? deadLetterStore,
    DateTime Function()? clock,
  })  : _idGenerator = idGenerator,
        _deadStore = deadLetterStore ?? InMemoryMutationStore(),
        assert(
          deadLetterLimit == null || deadLetterLimit > 0,
          'deadLetterLimit must be positive',
        ),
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

  /// Longest a send may take before it counts as a failed attempt, or null for
  /// no limit. The handler cannot be stopped: it keeps running, and the
  /// mutation is sent again later with the same id.
  final Duration? handlerTimeout;

  /// Most dead letters kept, or null for no limit. The oldest are discarded
  /// first, as by [discardDeadLetter].
  final int? deadLetterLimit;
  final String Function()? _idGenerator;
  final MutationStore _deadStore;
  final DateTime Function() _clock;

  static DateTime _utcNow() => DateTime.now().toUtc();

  late final _queued = Journal(store, _emit);
  late final _letters = Journal(_deadStore, _emit);
  List<Mutation> get _items => _queued.items;
  List<Mutation> get _dead => _letters.items;
  Future<void>? _loaded;
  Future<FlushResult>? _flushing;
  bool _isFlushing = false;
  bool _paused = false;
  bool _rerun = false;
  int _idCounter = 0;
  int _sent = 0;
  int _failed = 0;
  int _droppedCount = 0;
  final _sending = <String>{};
  final _dropping = <String>{};
  StreamController<QueueStatus>? _statusController;
  StreamController<QueueEvent>? _eventController;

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

  /// What happens to individual mutations. A broadcast stream; listen before
  /// the changes you want to see.
  Stream<QueueEvent> get events =>
      (_eventController ??= StreamController<QueueEvent>.broadcast()).stream;

  /// Whether [pause] is in effect.
  bool get isPaused => _paused;

  /// Stops new sends until [resume]. Sends already running finish normally,
  /// and mutations can still be enqueued. Not remembered across restarts.
  void pause() {
    if (_paused) return;
    _paused = true;
    _emit();
  }

  /// Allows sends again. Call [flush] to send what is waiting; a flush that is
  /// still running picks it up by itself.
  void resume() {
    if (!_paused) return;
    _paused = false;
    if (_isFlushing) _rerun = true;
    _emit();
  }

  /// Stops the [status] and [events] streams. The queue itself stays usable.
  Future<void> dispose() async {
    final status = _statusController;
    final events = _eventController;
    _statusController = null;
    _eventController = null;
    await Future.wait([
      if (status != null) status.close(),
      if (events != null) events.close(),
    ]);
  }

  void _event(QueueEventType type, Mutation mutation, [Object? error]) =>
      _eventController?.add(QueueEvent(type, mutation, error));

  QueueStatus _snapshot() => QueueStatus(
        pending: _items.length,
        deadLetters: _dead.length,
        isFlushing: _isFlushing,
        isPaused: _paused,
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
    return await _revive((m) => m.id == id) > 0;
  }

  /// Moves every dead letter, or those matching [where], back to the queue
  /// with a fresh attempt count. Returns how many were moved. One that depends
  /// on a dead letter left behind is dropped again by the next [flush].
  Future<int> retryAllDeadLetters({bool Function(Mutation)? where}) async {
    await _ensureLoaded();
    return _revive(where ?? (_) => true);
  }

  Future<int> _revive(bool Function(Mutation) matches) async {
    final revived = [
      for (final m in _dead.where(matches))
        m.copyWith(attempts: 0, clearRetryAt: true),
    ];
    if (revived.isEmpty) return 0;
    final ids = {for (final m in revived) m.id};
    await _queued.commit((items) {
      final present = {for (final m in items) m.id};
      return [...items, ...revived.where((m) => !present.contains(m.id))];
    });
    await _letters.commit(_without(ids));
    if (_isFlushing) _rerun = true;
    for (final m in revived) {
      _event(QueueEventType.revived, m);
    }
    return revived.length;
  }

  /// Forgets the dead letter [id]. Returns false if there is none. Pending
  /// mutations that depend on it are dead-lettered first, not released.
  Future<bool> discardDeadLetter(String id) async {
    await _ensureLoaded();
    if (!_dead.any((m) => m.id == id)) return false;
    await _discard({id});
    return true;
  }

  /// Forgets every dead letter. Pending mutations that depend on one are
  /// dead-lettered, and stay listed.
  Future<void> clearDeadLetters() async {
    await _ensureLoaded();
    await _discard({for (final m in _dead) m.id});
  }

  /// A dependency that is gone counts as sent, so the dependents of a dead
  /// letter must be dropped before it is forgotten.
  Future<void> _discard(Set<String> ids) async {
    final waiting = {for (final m in _items) m.id};
    final gone = ids.difference(waiting);
    final dependents = [
      for (final m in _items)
        if (!ids.contains(m.id) &&
            !_sending.contains(m.id) &&
            m.dependsOn.any(gone.contains))
          m,
    ];
    for (final m in dependents) {
      final dependency = m.dependsOn.firstWhere(gone.contains);
      await _drop(m, _deadDependency(dependency));
    }
    await _letters.commit(_without(ids));
  }

  static PermanentFailure _deadDependency(String id) =>
      PermanentFailure('dependency $id was dead-lettered');

  static Change _without(Set<String> ids) => (items) => [
        for (final m in items)
          if (!ids.contains(m.id)) m,
      ];

  /// Removes pending mutations: the one with [id], or all of [entityKey]
  /// (pass exactly one). Pending mutations that depend on a cancelled one are
  /// cancelled too. One being sent right now cannot be cancelled. Cancelled
  /// mutations are not dead-lettered. Returns what was removed.
  Future<List<Mutation>> cancel({String? id, String? entityKey}) async {
    if ((id == null) == (entityKey == null)) {
      throw ArgumentError('Pass either id or entityKey.');
    }
    await _ensureLoaded();
    bool free(Mutation m) =>
        !_sending.contains(m.id) && !_dropping.contains(m.id);
    final ids = {
      for (final m in _items)
        if ((m.id == id || m.entityKey == entityKey) && free(m)) m.id,
    };
    var grew = ids.isNotEmpty;
    while (grew) {
      grew = false;
      for (final m in _items) {
        if (free(m) && m.dependsOn.any(ids.contains) && ids.add(m.id)) {
          grew = true;
        }
      }
    }
    if (ids.isEmpty) return const [];
    final removed = [
      for (final m in _items)
        if (ids.contains(m.id)) m,
    ];
    await _queued.commit(_without(ids));
    for (final m in removed) {
      _event(QueueEventType.cancelled, m);
    }
    return removed;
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
    final added = await enqueueAll([
      MutationDraft(
        type: type,
        entityKey: entityKey,
        payload: payload,
        id: id,
        priority: priority,
        dependsOn: dependsOn,
        mergeKey: mergeKey,
        mergePayload: mergePayload,
      ),
    ]);
    return added.single;
  }

  /// Adds several mutations with one save: either all are stored or, if the
  /// save fails, none. Each draft behaves like an [enqueue] call, in order.
  /// Returns the resulting mutations in the order of [drafts].
  Future<List<Mutation>> enqueueAll(Iterable<MutationDraft> drafts) async {
    await _ensureLoaded();
    final items = List.of(_items);
    final indexOf = {for (var i = 0; i < items.length; i++) items[i].id: i};
    // Built only if a draft has a mergeKey.
    Map<(String, String), int>? mergeable;
    bool canMerge(Mutation m) =>
        !_sending.contains(m.id) && !_dropping.contains(m.id);
    final results = <Mutation>[];
    final changed = <String, Mutation>{};
    final events = <QueueEvent>[];
    for (final draft in drafts) {
      final id = draft.id ?? (_idGenerator?.call() ?? _newId());
      final existing = indexOf[id];
      if (existing != null) {
        results.add(items[existing]);
        continue;
      }
      final mergeKey = draft.mergeKey;
      int? target;
      if (mergeKey != null) {
        if (mergeable == null) {
          mergeable = {};
          for (var i = 0; i < items.length; i++) {
            final m = items[i];
            final key = m.mergeKey;
            if (key != null && canMerge(m)) {
              mergeable.putIfAbsent((m.entityKey, key), () => i);
            }
          }
        }
        target = mergeable[(draft.entityKey, mergeKey)];
      }
      final Mutation mutation;
      if (target != null) {
        final old = items[target];
        mutation = old.copyWith(
          payload: draft.mergePayload?.call(old.payload, draft.payload) ??
              draft.payload,
          priority:
              draft.priority > old.priority ? draft.priority : old.priority,
          dependsOn: _mergedDependencies(old, draft.dependsOn, items, indexOf),
          attempts: 0,
          clearRetryAt: true,
        );
        items[target] = mutation;
        events.add(QueueEvent(QueueEventType.merged, mutation));
      } else {
        mutation = Mutation(
          id: id,
          entityKey: draft.entityKey,
          type: draft.type,
          payload: draft.payload,
          priority: draft.priority,
          dependsOn: draft.dependsOn,
          mergeKey: mergeKey,
          createdAt: _clock(),
        );
        indexOf[id] = items.length;
        if (mergeKey != null) {
          mergeable![(draft.entityKey, mergeKey)] = items.length;
        }
        items.add(mutation);
        events.add(QueueEvent(QueueEventType.enqueued, mutation));
      }
      changed[mutation.id] = mutation;
      results.add(mutation);
    }
    if (changed.isEmpty) return results;
    // Tells a running flush to pick these up once they are saved.
    if (_isFlushing) _rerun = true;
    await _queued.commit((current) {
      final added = Map.of(changed);
      return [
        for (final m in current) added.remove(m.id) ?? m,
        ...added.values,
      ];
    });
    for (final event in events) {
      _eventController?.add(event);
    }
    return results;
  }

  /// The dependencies of [old] plus the [added] ones, leaving out any that
  /// would make [old] wait for itself.
  List<String> _mergedDependencies(
    Mutation old,
    List<String> added,
    List<Mutation> items,
    Map<String, int> indexOf,
  ) {
    // A fresh `seen` per id (one shared between them would forget which paths
    // led back), and no recursion, so long chains cannot overflow the stack.
    bool waitsOnOld(String from) {
      final seen = <String>{};
      final todo = [from];
      while (todo.isNotEmpty) {
        final id = todo.removeLast();
        if (id == old.id) return true;
        final index = indexOf[id];
        if (index != null && seen.add(id)) todo.addAll(items[index].dependsOn);
      }
      return false;
    }

    final known = old.dependsOn.toSet();
    return [
      ...old.dependsOn,
      for (final id in added)
        if (!waitsOnOld(id) && known.add(id)) id,
    ];
  }

  /// Tries to send everything pending, including mutations enqueued while a
  /// flush is already running (the running flush loops once more for them).
  /// Overlapping calls share one run. An entity whose mutation failed during
  /// that run is not retried again until the next [flush] after it ends.
  ///
  /// Throws if the [store] fails to load or save. A mutation whose removal
  /// could not be saved stays queued and will be sent again, so servers must
  /// honour [Mutation.id] as an idempotency key.
  Future<void> flush() => flushWithResult().then<void>((_) {});

  /// Like [flush], and returns what the run did. Overlapping calls share the
  /// run, so they get the same summary.
  Future<FlushResult> flushWithResult() {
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

  Future<FlushResult> _flushLoop() async {
    final blocked = <String>{};
    _sent = _failed = _droppedCount = 0;
    _isFlushing = true;
    _emit();
    try {
      do {
        _rerun = false;
        await _runFlush(blocked);
      } while (_rerun);
      return FlushResult(
        sent: _sent,
        failed: _failed,
        dropped: _droppedCount,
        pending: _items.length,
      );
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
    // A mutation whose save fails must not be sent.
    await _queued.settled;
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
      if (failure == null && !_paused && room > 0) {
        for (final job in _readyJobs(roundIds, blocked, running).take(room)) {
          running.add(job.entityKey);
          unawaited(
            job.run(blocked).catchError((Object error, StackTrace trace) {
              failure ??= error;
              failureTrace ??= trace;
            }).whenComplete(() {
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
          // One that is pending again (enqueued anew) is waited for instead.
          : m.dependsOn
              .where((d) => deadIds.contains(d) && !entityOf.containsKey(d))
              .firstOrNull;
      if (deadDependency != null) {
        jobs.add(
          _Job(m.entityKey, (_) => _drop(m, _deadDependency(deadDependency))),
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
        final sending = handler(mutation);
        final limit = handlerTimeout;
        await (limit == null ? sending : sending.timeout(limit));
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
      _sent++;
      _event(QueueEventType.sent, mutation);
      // An id that was dead-lettered, enqueued again and now sent must not
      // still count as dead for what depends on it. Both lists change before
      // the first await, so `waitFor` never sees a sent mutation as pending.
      await Future.wait([
        if (_dead.any((m) => m.id == mutation.id))
          _letters.commit(_without({mutation.id})),
        _remove(mutation.id),
      ]);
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
    // The id is what says which mutation is replaced; a different one would
    // leave the old mutation queued and resent forever.
    final next = Mutation(
      id: mutation.id,
      entityKey: resolved.entityKey,
      type: resolved.type,
      payload: resolved.payload,
      attempts: attempts,
      createdAt: resolved.createdAt,
      priority: resolved.priority,
      dependsOn: resolved.dependsOn,
      mergeKey: resolved.mergeKey,
      lastError: '$conflict',
    );
    if (attempts >= maxAttempts) {
      await _drop(next, conflict);
      return;
    }
    _failed++;
    _event(QueueEventType.failed, next, conflict);
    await _replace(next);
  }

  Future<void> _handleFailure(
    Mutation mutation,
    Exception error,
    Set<String> blocked,
  ) async {
    final attempts = mutation.attempts + 1;
    final delay =
        error is RetryLater ? error.delay : backoff?.delayFor(attempts);
    final failed = mutation.copyWith(
      attempts: attempts,
      lastError: '$error',
      retryAt: delay == null ? null : _clock().add(delay),
      clearRetryAt: delay == null,
    );
    if (attempts >= maxAttempts) {
      await _drop(failed, error);
      return;
    }
    blocked.add(mutation.entityKey); // keep order: later ones wait
    _failed++;
    _event(QueueEventType.failed, failed, error);
    await _replace(failed);
  }

  /// Moves [mutation] to the dead letters and reports it. The dead letter is
  /// saved first: if that fails the mutation stays queued.
  Future<void> _drop(Mutation mutation, Object error) async {
    if (!_dropping.add(mutation.id)) return;
    try {
      final dead = mutation.copyWith(lastError: '$error', clearRetryAt: true);
      await _letters.commit(
        (letters) => [
          ..._without({dead.id})(letters),
          dead,
        ],
      );
      try {
        await _remove(mutation.id);
      } finally {
        _droppedCount++;
        _event(QueueEventType.dropped, dead, error);
        _notifyDropped(mutation, error);
      }
      final limit = deadLetterLimit;
      while (limit != null && _dead.length > limit) {
        await _discard({_dead.first.id});
      }
    } finally {
      _dropping.remove(mutation.id);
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

  Future<void> _remove(String id) => _queued.commit(_without({id}));

  Future<void> _replace(Mutation next) => _queued.commit(
        (items) => [for (final m in items) m.id == next.id ? next : m],
      );

  /// Loads once; a failed load is forgotten so the next call tries again.
  Future<void> _ensureLoaded() =>
      _loaded ??= _load().catchError((Object error, StackTrace stackTrace) {
        _loaded = null;
        Error.throwWithStackTrace(error, stackTrace);
      });

  Future<void> _load() async {
    await _queued.load();
    await _letters.load();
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
