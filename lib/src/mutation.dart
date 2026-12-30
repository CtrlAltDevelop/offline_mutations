import 'dart:math';

/// A single queued write, e.g. "rename note 42".
///
/// [id] doubles as an idempotency key: send it to your server (for example as
/// an `Idempotency-Key` header) so a retry after a lost response is safe.
///
/// [entityKey] decides ordering: mutations that share a key run strictly one
/// after another, mutations with different keys run in parallel.
final class Mutation {
  /// Creates a mutation. [payload] is copied and made unmodifiable;
  /// [createdAt] defaults to now.
  Mutation({
    required this.id,
    required this.entityKey,
    required this.type,
    Map<String, Object?> payload = const {},
    this.attempts = 0,
    DateTime? createdAt,
    this.priority = 0,
    List<String> dependsOn = const [],
    this.mergeKey,
    this.retryAt,
    this.lastError,
  })  : payload = Map.unmodifiable(payload),
        dependsOn = List.unmodifiable(dependsOn),
        createdAt = createdAt ?? DateTime.now().toUtc();

  /// Reads a mutation written by [toJson]; throws [FormatException] otherwise.
  factory Mutation.fromJson(Map<String, Object?> json) {
    if (json
        case {
          'id': final String id,
          'entityKey': final String entityKey,
          'type': final String type,
          'payload': final Map<String, Object?> payload,
          'attempts': final int attempts,
          'createdAt': final String createdAt,
        }) {
      final priority = json['priority'];
      final dependsOn = json['dependsOn'];
      final mergeKey = json['mergeKey'];
      final lastError = json['lastError'];
      if (priority is! int? ||
          dependsOn is! List<Object?>? ||
          (dependsOn?.any((d) => d is! String) ?? false) ||
          mergeKey is! String? ||
          lastError is! String?) {
        throw FormatException('Malformed mutation: $json');
      }
      return Mutation(
        id: id,
        entityKey: entityKey,
        type: type,
        payload: payload,
        attempts: attempts,
        createdAt: DateTime.parse(createdAt),
        priority: priority ?? 0,
        dependsOn: [...?dependsOn?.cast<String>()],
        mergeKey: mergeKey,
        retryAt: switch (json['retryAt']) {
          final String text => DateTime.parse(text),
          _ => null,
        },
        lastError: lastError,
      );
    }
    throw FormatException('Malformed mutation: $json');
  }

  /// Unique id, also the idempotency key to send to the server.
  final String id;

  /// Ordering group: same key runs in order, different keys in parallel.
  final String entityKey;

  /// What to do, in your own vocabulary (e.g. `notes/rename`).
  final String type;

  /// JSON-encodable data your handler needs to perform the write.
  final Map<String, Object?> payload;

  /// How many times sending this mutation has failed so far.
  final int attempts;

  /// When the mutation was created (UTC).
  final DateTime createdAt;

  /// Higher runs first among the pending mutations of one entity
  /// (default 0; equal priorities keep enqueue order).
  final int priority;

  /// Ids of mutations that must be sent (and gone from the queue) first.
  final List<String> dependsOn;

  /// Pending mutations of one entity with the same key are merged on enqueue.
  final String? mergeKey;

  /// Earliest time (UTC) this mutation may be sent again after a failure.
  final DateTime? retryAt;

  /// Text of the error that last made this mutation fail or be dropped.
  final String? lastError;

  /// Returns a copy with some fields changed. Pass `clearRetryAt: true` to
  /// remove [retryAt] (a plain `null` means "keep").
  Mutation copyWith({
    int? attempts,
    Map<String, Object?>? payload,
    int? priority,
    DateTime? retryAt,
    bool clearRetryAt = false,
    String? lastError,
    List<String>? dependsOn,
  }) =>
      Mutation(
        id: id,
        entityKey: entityKey,
        type: type,
        payload: payload ?? this.payload,
        attempts: attempts ?? this.attempts,
        createdAt: createdAt,
        priority: priority ?? this.priority,
        dependsOn: dependsOn ?? this.dependsOn,
        mergeKey: mergeKey,
        retryAt: clearRetryAt ? null : retryAt ?? this.retryAt,
        lastError: lastError ?? this.lastError,
      );

  /// JSON form understood by [Mutation.fromJson]. Optional fields are only
  /// written when set, so files stay readable by older versions.
  Map<String, Object?> toJson() => {
        'id': id,
        'entityKey': entityKey,
        'type': type,
        'payload': payload,
        'attempts': attempts,
        'createdAt': createdAt.toIso8601String(),
        if (priority != 0) 'priority': priority,
        if (dependsOn.isNotEmpty) 'dependsOn': dependsOn,
        if (mergeKey != null) 'mergeKey': mergeKey,
        if (retryAt != null) 'retryAt': retryAt!.toIso8601String(),
        if (lastError != null) 'lastError': lastError,
      };

  @override
  String toString() => 'Mutation($type on $entityKey, id: $id, '
      'attempts: $attempts)';
}

/// Throw from a handler when retrying can never succeed (e.g. HTTP 400/422).
/// The mutation is dropped immediately instead of being retried.
final class PermanentFailure implements Exception {
  /// Creates a failure with a human-readable [message].
  const PermanentFailure(this.message);

  /// Why retrying is pointless (e.g. the server's error body).
  final String message;

  @override
  String toString() => 'PermanentFailure: $message';
}

/// Throw from a handler to say when to try again, e.g. from a `Retry-After`
/// header. It counts as a failed attempt, and [delay] replaces the backoff.
final class RetryLater implements Exception {
  /// Retry no sooner than [delay] from now.
  const RetryLater(this.delay);

  /// How long to wait.
  final Duration delay;

  @override
  String toString() => 'RetryLater: $delay';
}

/// Throw from a handler when the server rejected the write because its data
/// changed meanwhile (e.g. HTTP 409). With a `conflictResolver` the queue
/// asks it what to do; without one this is an ordinary failure.
final class ConflictException implements Exception {
  /// Creates a conflict; [serverState] is whatever the server sent back.
  const ConflictException([this.serverState]);

  /// The server's current version of the data, if it told you.
  final Object? serverState;

  @override
  String toString() => 'ConflictException: $serverState';
}

/// Delay before retrying a failed mutation: `base * factor^(attempts - 1)`,
/// never more than [max], shortened by up to [jitter].
final class BackoffPolicy {
  /// Creates a policy; the defaults give 1s, 2s, 4s ... up to 5 minutes.
  const BackoffPolicy({
    this.base = const Duration(seconds: 1),
    this.factor = 2,
    this.max = const Duration(minutes: 5),
    this.jitter = 0,
    this.random,
  }) : assert(jitter >= 0 && jitter <= 1, 'jitter must be between 0 and 1');

  /// Delay after the first failure.
  final Duration base;

  /// Multiplier applied for each further failure.
  final double factor;

  /// Upper bound for the delay.
  final Duration max;

  /// Fraction (0 to 1) of the delay that is randomly taken off, so many
  /// clients do not retry at the same moment. 0 (default) is exact.
  final double jitter;

  /// Source of the jitter; pass a seeded one in tests.
  final Random? random;

  static final _random = Random();

  /// How long to wait after the [attempts]-th failure (1 = first).
  Duration delayFor(int attempts) {
    var micros = base.inMicroseconds.toDouble();
    for (var i = 1; i < attempts && micros < max.inMicroseconds; i++) {
      micros *= factor;
    }
    var delay = micros.clamp(0, max.inMicroseconds);
    if (jitter > 0) delay *= 1 - jitter * (random ?? _random).nextDouble();
    return Duration(microseconds: delay.round());
  }
}

/// Snapshot of the queue, emitted by [OfflineQueue.status].
final class QueueStatus {
  /// Creates a snapshot.
  const QueueStatus({
    required this.pending,
    required this.deadLetters,
    required this.isFlushing,
    this.isPaused = false,
    this.nextRetryAt,
  });

  /// Mutations still waiting to be sent.
  final int pending;

  /// Mutations given up on and kept for inspection.
  final int deadLetters;

  /// Whether a flush is running.
  final bool isFlushing;

  /// Whether sending is paused.
  final bool isPaused;

  /// Earliest backoff expiry among pending mutations, if any.
  final DateTime? nextRetryAt;

  @override
  String toString() =>
      'QueueStatus(pending: $pending, deadLetters: $deadLetters, '
      'isFlushing: $isFlushing, isPaused: $isPaused, nextRetryAt: $nextRetryAt)';
}
