import 'dart:convert';

import 'codec.dart';
import 'mutation.dart';
import 'mutation_store.dart';

/// Persists the queue as one JSON string wherever you can keep a string:
/// `shared_preferences`, `localStorage`, secure storage, a database column.
/// Works on the web. Encrypt or compress inside [read] and [write].
///
/// It uses the format of `JsonFileMutationStore`.
final class StringMutationStore implements MutationStore {
  /// [read] returns the last written text, or null if there is none; [write]
  /// replaces it.
  const StringMutationStore({required this.read, required this.write});

  /// Returns the stored text.
  final Future<String?> Function() read;

  /// Replaces the stored text.
  final Future<void> Function(String text) write;

  @override
  Future<List<Mutation>> load() async =>
      decodeMutations(await read() ?? '', 'StringMutationStore');

  @override
  Future<void> save(List<Mutation> mutations) =>
      write(jsonEncode([for (final m in mutations) m.toJson()]));
}
