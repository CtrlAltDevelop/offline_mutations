import 'dart:async';

import 'mutation.dart';
import 'mutation_store.dart';

/// Sends one mutation to your backend. Throw to signal failure:
/// [PermanentFailure] drops the mutation, any other [Exception] retries it.
typedef MutationHandler = Future<void> Function(Mutation mutation);

/// Called when a mutation is given up on, with the error that caused it.
typedef DroppedCallback = void Function(Mutation mutation, Object error);

/// A persistent, ordered outbox for writes made while offline.
///
/// * Mutations sharing an `entityKey` run strictly in order; a transient
///   failure pauses that entity's chain until the next [flush].
/// * Different entities flush in parallel.
/// * Retry timing is up to you: call [flush] when connectivity returns, on
///   app start, or from a timer.
// ponytail: no built-in backoff timer or connectivity listener. Add a
// `flushOn(Stream<bool>)` helper if callers keep re-implementing it.
class OfflineQueue {
  /// Creates a queue backed by [store] that sends mutations through
  /// [handler]. A mutation is dropped after [maxAttempts] failed sends;
  /// [onDropped] hears about every drop. Pass `idGenerator` to control the
  /// ids (idempotency keys) given to mutations.
  OfflineQueue({
    required this.store,
    required this.handler,
    this.maxAttempts = 5,
    this.onDropped,
    String Function()? idGenerator,
  })  : assert(maxAttempts > 0, 'maxAttempts must be positive'),
        _idGenerator = idGenerator;

  /// Where pending mutations are persisted.
  final MutationStore store;

  /// Sends one mutation to the backend.
  final MutationHandler handler;

  /// Failed sends after which a mutation is dropped.
  final int maxAttempts;

  /// Called whenever a mutation is given up on.
  final DroppedCallback? onDropped;
  final String Function()? _idGenerator;

  List<Mutation> _items = const [];
  Future<void>? _loaded;
  Future<void> _saves = Future.value();
  Future<void>? _flushing;
  bool _rerun = false;
  int _idCounter = 0;

  /// Snapshot of everything still waiting to be sent.
  Future<List<Mutation>> get pending async {
    await _ensureLoaded();
    return List.unmodifiable(_items);
  }

  /// Adds a mutation. If a pending mutation already has [id], nothing is
  /// added and the existing one is returned.
  Future<Mutation> enqueue({
    required String type,
    required String entityKey,
    Map<String, Object?> payload = const {},
    String? id,
  }) async {
    await _ensureLoaded();
    final mutationId = id ?? (_idGenerator?.call() ?? _newId());
    for (final existing in _items) {
      if (existing.id == mutationId) return existing;
    }
    final mutation = Mutation(
      id: mutationId,
      entityKey: entityKey,
      type: type,
      payload: payload,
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

  Future<void> _flushLoop() async {
    final blocked = <String>{};
    try {
      do {
        _rerun = false;
        await _runFlush(blocked);
      } while (_rerun);
    } finally {
      _flushing = null;
    }
  }

  Future<void> _runFlush(Set<String> blocked) async {
    await _ensureLoaded();
    final chains = <String, List<Mutation>>{};
    for (final mutation in _items) {
      if (blocked.contains(mutation.entityKey)) continue;
      (chains[mutation.entityKey] ??= []).add(mutation);
    }
    await Future.wait(chains.values.map((chain) => _runChain(chain, blocked)));
  }

  Future<void> _runChain(List<Mutation> chain, Set<String> blocked) async {
    for (final mutation in chain) {
      try {
        await handler(mutation);
      } on PermanentFailure catch (error) {
        await _drop(mutation, error);
        continue;
      } on Exception catch (error) {
        final failed = mutation.copyWith(attempts: mutation.attempts + 1);
        if (failed.attempts >= maxAttempts) {
          await _drop(failed, error);
          continue;
        }
        blocked.add(mutation.entityKey);
        await _commit([for (final m in _items) m.id == failed.id ? failed : m]);
        return; // keep order: later mutations of this entity wait
      }
      await _remove(mutation.id);
    }
  }

  /// Removes [mutation] and reports it, even if saving the removal fails.
  Future<void> _drop(Mutation mutation, Object error) async {
    try {
      await _remove(mutation.id);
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
  Future<void> _ensureLoaded() => _loaded ??= store.load().then(
        (items) {
          _items = items;
        },
        onError: (Object error, StackTrace stackTrace) {
          _loaded = null;
          Error.throwWithStackTrace(error, stackTrace);
        },
      );

  /// Swaps the in-memory list at once, then persists it. If the save fails
  /// and nothing else changed the list meanwhile, memory goes back to what is
  /// on disk. Saves are chained so they hit the store in order, and a failed
  /// one does not block later ones.
  Future<void> _commit(List<Mutation> next) async {
    final previous = _items;
    _items = next;
    final save = _saves.then((_) => store.save(next));
    _saves = save.then((_) {}, onError: (Object _) {});
    try {
      await save;
    } on Object {
      if (identical(_items, next)) _items = previous;
      rethrow;
    }
  }

  String _newId() =>
      '${DateTime.now().microsecondsSinceEpoch.toRadixString(36)}'
      '-${(_idCounter++).toRadixString(36)}';
}
