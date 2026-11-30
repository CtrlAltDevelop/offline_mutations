import 'dart:convert';
import 'dart:io';

import 'mutation.dart';
import 'mutation_store.dart';

/// Persists the queue as one JSON file.
///
/// Writes go to a temp file first and are then renamed over the real one, so
/// a crash mid-write never leaves a half-written queue behind.
final class JsonFileMutationStore implements MutationStore {
  /// Stores the queue in [file]; missing folders are created on first save.
  const JsonFileMutationStore(this.file);

  /// The JSON file holding the queue.
  final File file;

  @override
  Future<List<Mutation>> load() async {
    if (!await file.exists()) return const [];
    final text = await file.readAsString();
    if (text.trim().isEmpty) return const [];

    final decoded = jsonDecode(text);
    if (decoded is! List<Object?>) {
      throw FormatException('Expected a JSON list in ${file.path}');
    }
    return [
      for (final item in decoded)
        if (item case final Map<String, Object?> map)
          Mutation.fromJson(map)
        else
          throw FormatException('Malformed entry in ${file.path}: $item'),
    ];
  }

  @override
  Future<void> save(List<Mutation> mutations) async {
    await file.parent.create(recursive: true);
    final temp = File('${file.path}.tmp');
    await temp.writeAsString(
      jsonEncode([for (final m in mutations) m.toJson()]),
      flush: true,
    );
    await temp.rename(file.path);
  }
}
