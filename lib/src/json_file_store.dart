import 'dart:convert';
import 'dart:io';

import 'mutation.dart';
import 'mutation_store.dart';

/// Persists the queue as one JSON file.
///
/// Writes go to a temp file first and are then renamed over the real one, so
/// a crash mid-write never leaves a half-written queue behind. Saves that
/// pile up while a write runs are batched into one write of the newest list.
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
  Future<void> save(List<Mutation> mutations) => _writers
      .putIfAbsent(file.absolute.path, _Writer.new)
      .save(mutations, _write);

  Future<void> _write(List<Mutation> mutations) async {
    await file.parent.create(recursive: true);
    final temp = File('${file.path}.tmp');
    await temp.writeAsString(
      jsonEncode([for (final m in mutations) m.toJson()]),
      flush: true,
    );
    await temp.rename(file.path);
  }

  // One writer per path, so stores sharing a file never share a temp file
  // at the same time.
  static final _writers = <String, _Writer>{};
}

/// Runs one write at a time. Saves that arrive during a write share the
/// single next write, which stores the newest list, so a burst of N saves
/// costs at most two writes.
final class _Writer {
  List<Mutation> _latest = const [];
  Future<void>? _running;
  Future<void>? _waiting;

  Future<void> save(
    List<Mutation> mutations,
    Future<void> Function(List<Mutation>) write,
  ) {
    _latest = mutations;
    final running = _running;
    if (running == null) return _start(write);
    return _waiting ??= running.then((_) {}, onError: (Object _) {}).then((_) {
      _waiting = null;
      return _start(write);
    });
  }

  Future<void> _start(Future<void> Function(List<Mutation>) write) {
    final run = write(_latest).whenComplete(() {
      _running = null;
    });
    return _running = run;
  }
}
