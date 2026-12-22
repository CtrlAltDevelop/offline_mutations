import 'mutation.dart';

/// Combines the old and the new payload when a mutation is merged.
typedef PayloadMerger =
    Map<String, Object?> Function(
      Map<String, Object?> existing,
      Map<String, Object?> incoming,
    );

/// One mutation to add with `OfflineQueue.enqueueAll`. The fields mean the
/// same as the parameters of `OfflineQueue.enqueue`.
final class MutationDraft {
  /// Describes a mutation to enqueue.
  const MutationDraft({
    required this.type,
    required this.entityKey,
    this.payload = const {},
    this.id,
    this.priority = 0,
    this.dependsOn = const [],
    this.mergeKey,
    this.mergePayload,
  });

  /// What to do.
  final String type;

  /// Ordering group.
  final String entityKey;

  /// Data for the handler.
  final Map<String, Object?> payload;

  /// Id (idempotency key), generated when null.
  final String? id;

  /// Higher goes first within the entity.
  final int priority;

  /// Ids that must be sent first.
  final List<String> dependsOn;

  /// Pending mutations of one entity with the same key are merged.
  final String? mergeKey;

  /// Combines the old and new payload of a merge.
  final PayloadMerger? mergePayload;
}

/// What one flush did, returned by `OfflineQueue.flush`.
final class FlushResult {
  /// Creates a summary.
  const FlushResult({
    required this.sent,
    required this.failed,
    required this.dropped,
    required this.pending,
  });

  /// Mutations the handler accepted.
  final int sent;

  /// Failed sends that left the mutation queued.
  final int failed;

  /// Mutations moved to the dead letters.
  final int dropped;

  /// Mutations still queued when the flush ended.
  final int pending;

  @override
  String toString() =>
      'FlushResult(sent: $sent, failed: $failed, dropped: $dropped, '
      'pending: $pending)';
}

/// What happened to a mutation.
enum QueueEventType {
  /// A new mutation was added and saved.
  enqueued,

  /// A pending mutation took over a newly enqueued one (same `mergeKey`).
  merged,

  /// The handler accepted it.
  sent,

  /// A send failed; it stays queued.
  failed,

  /// It was moved to the dead letters.
  dropped,

  /// It was removed by `OfflineQueue.cancel`.
  cancelled,

  /// It was moved from the dead letters back to the queue.
  revived,
}

/// One entry of `OfflineQueue.events`.
final class QueueEvent {
  /// Creates an event.
  const QueueEvent(this.type, this.mutation, [this.error]);

  /// What happened.
  final QueueEventType type;

  /// The mutation as it was after the change.
  final Mutation mutation;

  /// The error behind a [QueueEventType.failed] or
  /// [QueueEventType.dropped] event.
  final Object? error;

  @override
  String toString() => 'QueueEvent(${type.name}, $mutation)';
}
