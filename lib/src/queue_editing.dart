part of 'offline_queue.dart';

/// Where a pending mutation stands; see `OfflineQueue.stateOf`.
enum MutationState {
  /// It is being sent, or moved to the dead letters, right now.
  sending,

  /// It waits for a mutation in its `dependsOn`.
  waitingForDependency,

  /// Another mutation of the same entity goes first.
  waitingForEarlier,

  /// It failed and its `retryAt` is still ahead.
  backingOff,

  /// Nothing but `pause` holds it back.
  paused,

  /// The next `flush` will take it.
  ready,
}

/// Changing and inspecting what is already in an [OfflineQueue].
extension OfflineQueueEditing on OfflineQueue {
  /// Why the pending mutation [id] is or is not being sent, or null if it is
  /// not pending.
  Future<MutationState?> stateOf(String id) async {
    await _ensureLoaded();
    final mutation = _items.where((m) => m.id == id).firstOrNull;
    if (mutation == null) return null;
    bool busy(Mutation m) =>
        _sending.contains(m.id) || _dropping.contains(m.id);
    if (busy(mutation)) return MutationState.sending;
    final entityOf = {for (final m in _items) m.id: m.entityKey};
    if (mutation.dependsOn.any((d) => d != id && entityOf.containsKey(d))) {
      return MutationState.waitingForDependency;
    }
    Mutation? head;
    for (final m in _items) {
      if (m.entityKey != mutation.entityKey) continue;
      if (busy(m)) return MutationState.waitingForEarlier;
      final waitsOnSibling = m.dependsOn.any(
        (d) => d != m.id && entityOf[d] == m.entityKey,
      );
      if (waitsOnSibling) continue;
      if (head == null || m.priority > head.priority) head = m;
    }
    if (head?.id != id) return MutationState.waitingForEarlier;
    final retryAt = mutation.retryAt;
    if (retryAt != null && retryAt.isAfter(_clock())) {
      return MutationState.backingOff;
    }
    return _paused ? MutationState.paused : MutationState.ready;
  }

  /// Changes the pending mutation [id] in place, keeping its id and position.
  /// A new [payload] also resets its attempts and backoff. Emits a
  /// [QueueEventType.merged] event. Returns the new mutation, or null if it is
  /// not pending or is being sent.
  Future<Mutation?> update(
    String id, {
    Map<String, Object?>? payload,
    int? priority,
  }) async {
    await _ensureLoaded();
    final old = _items.where((m) => m.id == id).firstOrNull;
    if (old == null || _sending.contains(id) || _dropping.contains(id)) {
      return null;
    }
    if (payload == null && priority == null) return old;
    final next = old.copyWith(
      payload: payload,
      priority: priority,
      attempts: payload == null ? null : 0,
      clearRetryAt: payload != null,
    );
    if (_isFlushing) _rerun = true;
    await _replace(next);
    _event(QueueEventType.merged, next);
    return next;
  }

  /// Ends the backoff of the mutation [id], of all of [entityKey], or (with
  /// neither) of every pending one, so the next [flush] tries them. Attempts
  /// are kept. Returns how many were waiting. An entity that already failed in
  /// a running flush waits for the one after it.
  Future<int> retryNow({String? id, String? entityKey}) async {
    if (id != null && entityKey != null) {
      throw ArgumentError('Pass id or entityKey, not both.');
    }
    await _ensureLoaded();
    final now = _clock();
    final ids = {
      for (final m in _items)
        if ((m.retryAt?.isAfter(now) ?? false) &&
            (id == null || m.id == id) &&
            (entityKey == null || m.entityKey == entityKey))
          m.id,
    };
    if (ids.isEmpty) return 0;
    if (_isFlushing) _rerun = true;
    await _queued.commit(
      (items) => [
        for (final m in items)
          ids.contains(m.id) ? m.copyWith(clearRetryAt: true) : m,
      ],
    );
    return ids.length;
  }

  /// Puts back mutations read from elsewhere (another store, a backup, an
  /// export) as they are: id, attempts, `createdAt` and all. Ids already
  /// pending are skipped. Saves once. Returns how many were added.
  Future<int> restore(Iterable<Mutation> mutations) async {
    await _ensureLoaded();
    final ids = {for (final m in _items) m.id};
    final added = [
      for (final m in mutations)
        if (ids.add(m.id)) m,
    ];
    if (added.isEmpty) return 0;
    if (_isFlushing) _rerun = true;
    await _queued.commit((items) {
      final present = {for (final m in items) m.id};
      return [...items, ...added.where((m) => !present.contains(m.id))];
    });
    for (final m in added) {
      _event(QueueEventType.enqueued, m);
    }
    return added.length;
  }

  /// Forgets the dead letters matching [where], for example those older than a
  /// week. Pending mutations that depend on one are dead-lettered, as by
  /// [discardDeadLetter]. Returns how many were discarded.
  Future<int> discardDeadLetters(bool Function(Mutation) where) async {
    await _ensureLoaded();
    final ids = {
      for (final m in _dead)
        if (where(m)) m.id,
    };
    if (ids.isNotEmpty) await _discard(ids);
    return ids.length;
  }
}
