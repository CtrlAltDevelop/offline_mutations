import 'dart:async';

/// Handle of a running auto-flush schedule; see `OfflineQueue.startAutoFlush`.
final class AutoFlush {
  /// Starts calling [flush] every [interval] and whenever [trigger] emits.
  /// Failures go to [onError] (or the zone's uncaught-error handler).
  AutoFlush(
    Future<void> Function() flush, {
    Duration? interval,
    Stream<Object?>? trigger,
    void Function(Object error, StackTrace stackTrace)? onError,
  }) {
    if (interval == null && trigger == null) {
      throw ArgumentError('Pass an interval, a trigger, or both.');
    }
    void run() => flush().catchError((Object error, StackTrace trace) {
          (onError ?? Zone.current.handleUncaughtError)(error, trace);
        });
    if (interval != null) _timer = Timer.periodic(interval, (_) => run());
    _subscription = trigger?.listen(
      (_) => run(),
      onError: onError ?? Zone.current.handleUncaughtError,
    );
  }

  Timer? _timer;
  StreamSubscription<Object?>? _subscription;

  /// Stops the schedule. A flush already running finishes normally.
  Future<void> stop() async {
    _timer?.cancel();
    _timer = null;
    final subscription = _subscription;
    _subscription = null;
    await subscription?.cancel();
  }
}
