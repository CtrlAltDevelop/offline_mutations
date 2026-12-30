import 'mutation.dart';
import 'offline_queue.dart';

/// A handler that picks another handler by `Mutation.type`:
///
/// ```dart
/// final router = MutationRouter({'notes/create': createNote});
/// final queue = OfflineQueue(store: store, handler: router.call);
/// ```
final class MutationRouter {
  /// Sends each mutation to `routes[type]`, or to [fallback] for other types.
  MutationRouter(Map<String, MutationHandler> routes, {this.fallback})
      : routes = Map.unmodifiable(routes);

  /// The handler of each type.
  final Map<String, MutationHandler> routes;

  /// Handles types without a route.
  final MutationHandler? fallback;

  /// Sends [mutation]. Without a route or [fallback] it throws an ordinary
  /// [Exception], so the mutation is retried and in the end dead-lettered.
  Future<void> call(Mutation mutation) async {
    final handler = routes[mutation.type] ?? fallback;
    if (handler == null) {
      throw Exception('No route for mutation type "${mutation.type}"');
    }
    await handler(mutation);
  }
}
