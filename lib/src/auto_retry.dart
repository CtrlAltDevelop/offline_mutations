part of 'offline_queue.dart';

/// Handle of a running retry schedule; see `OfflineQueue.startAutoRetry`.
final class AutoRetry {
  AutoRetry._(this._queue, this._onError) {
    _subscription = _queue.status.listen((_) => _schedule(), onDone: stop);
    _queue._ensureLoaded().then((_) => _schedule(), onError: _report);
  }

  final OfflineQueue _queue;
  final void Function(Object error, StackTrace stackTrace)? _onError;
  late final StreamSubscription<QueueStatus> _subscription;
  Timer? _timer;
  DateTime? _scheduled;
  DateTime? _fired;
  bool _stopped = false;

  static const _longestTimer = Duration(days: 1);

  void _report(Object error, StackTrace stackTrace) =>
      (_onError ?? Zone.current.handleUncaughtError)(error, stackTrace);

  /// Sets the timer for the earliest `retryAt` not fired for yet. One that
  /// stays overdue (stuck behind another mutation) does not fire again.
  void _schedule() {
    if (_stopped) return;
    DateTime? next;
    final fired = _fired;
    if (!_queue._paused) {
      for (final m in _queue._items) {
        final at = m.retryAt;
        if (at == null || (fired != null && !at.isAfter(fired))) continue;
        if (next == null || at.isBefore(next)) next = at;
      }
    }
    if (next == _scheduled && (_timer?.isActive ?? false)) return;
    _timer?.cancel();
    _scheduled = next;
    if (next == null) return;
    var delay = next.difference(_queue._clock());
    if (delay.isNegative) delay = Duration.zero;
    // Browsers overflow timers longer than 24.8 days and fire them at once, so
    // a long wait is made of shorter ones.
    final partial = delay > _longestTimer;
    // Timers are coarser than timestamps; firing early would skip the retry.
    final wait =
        partial ? _longestTimer : delay + const Duration(milliseconds: 1);
    _timer = Timer(wait, () {
      if (partial) return _schedule();
      _fired = next;
      unawaited(_run().catchError(_report).whenComplete(_schedule));
    });
  }

  Future<void> _run() async {
    // A running flush will not retry an entity that failed in it.
    final running = _queue._flushing;
    if (running != null) {
      await running.then<void>((_) {}, onError: (Object _) {});
    }
    if (!_stopped) await _queue.flush();
  }

  /// Stops the schedule. A flush already running finishes normally.
  Future<void> stop() async {
    if (_stopped) return;
    _stopped = true;
    _timer?.cancel();
    await _subscription.cancel();
  }
}

/// Flushing when a backed-off mutation becomes due.
extension OfflineQueueAutoRetry on OfflineQueue {
  /// Calls [flush] whenever a mutation's `retryAt` arrives, so backoff and
  /// [RetryLater] delays need no polling. It does not send mutations that have
  /// not failed: keep calling [flush] (or use [startAutoFlush]) for those.
  ///
  /// Flush errors go to [onError], or to the zone's uncaught-error handler.
  /// Ends on `stop()` or [dispose].
  AutoRetry startAutoRetry({
    void Function(Object error, StackTrace stackTrace)? onError,
  }) =>
      AutoRetry._(this, onError);
}
