import 'mutation.dart';

/// Where pending mutations live between app launches.
///
/// The queue always saves the full list, so an implementation only needs
/// "read everything" and "replace everything".
// ponytail: whole-list rewrite is O(n) per change; fine for hundreds of
// mutations, switch to an append log or a database if queues get huge.
abstract interface class MutationStore {
  /// Returns every stored mutation in queue order (empty if none).
  Future<List<Mutation>> load();

  /// Replaces everything stored with [mutations].
  Future<void> save(List<Mutation> mutations);
}

/// Non-persistent store, for tests and for apps that only need in-session
/// retries.
final class InMemoryMutationStore implements MutationStore {
  List<Mutation> _items = const [];

  @override
  Future<List<Mutation>> load() async => List.of(_items);

  @override
  Future<void> save(List<Mutation> mutations) async {
    _items = List.of(mutations);
  }
}
