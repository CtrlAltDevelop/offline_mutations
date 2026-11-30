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
  })  : payload = Map.unmodifiable(payload),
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
      return Mutation(
        id: id,
        entityKey: entityKey,
        type: type,
        payload: payload,
        attempts: attempts,
        createdAt: DateTime.parse(createdAt),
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

  /// Returns a copy with a different [attempts] count.
  Mutation copyWith({int? attempts}) => Mutation(
        id: id,
        entityKey: entityKey,
        type: type,
        payload: payload,
        attempts: attempts ?? this.attempts,
        createdAt: createdAt,
      );

  /// JSON form understood by [Mutation.fromJson].
  Map<String, Object?> toJson() => {
        'id': id,
        'entityKey': entityKey,
        'type': type,
        'payload': payload,
        'attempts': attempts,
        'createdAt': createdAt.toIso8601String(),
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
