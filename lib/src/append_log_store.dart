import 'dart:convert';
import 'dart:io';

import 'codec.dart';
import 'mutation.dart';
import 'mutation_store.dart';

/// Persists the queue as an append-only log (one JSON object per line), so a
/// change costs one small append instead of rewriting the whole file.
///
/// Each line is `{"put": <mutation>}` or `{"del": "<id>"}`. When the log
/// holds much more than the live data it is compacted: rewritten atomically
/// (temp file, then rename) with one line per live mutation. A half-written
/// last line (crash mid-append) is ignored. It also reads a file written by
/// `JsonFileMutationStore`, and rewrites it as a log on the first save.
///
/// Call [load] before [save] (the queue always does). Use one instance per
/// file.
final class AppendLogMutationStore implements MutationStore {
  /// Stores the queue in [file]. The log is compacted once it has more than
  /// `2 * live + compactAfter` lines.
  AppendLogMutationStore(this.file, {this.compactAfter = 100});

  /// The log file.
  final File file;

  /// Slack, in lines, before the log is compacted.
  final int compactAfter;

  Map<String, String>? _live; // id -> encoded mutation, in queue order
  final _encoded = Expando<String>();
  int _lines = 0;
  bool _needsRewrite = false;
  Future<void> _serial = Future.value();

  @override
  Future<List<Mutation>> load() async {
    // Published only once the file parsed, so a failed load leaves no partial
    // state for compact() to write out.
    final live = <String, String>{};
    _live = null;
    _lines = 0;
    _needsRewrite = false;
    if (!await file.exists()) {
      _live = live;
      return const [];
    }
    final bytes = await file.readAsBytes();
    var torn = false;
    String text;
    try {
      text = utf8.decode(bytes);
    } on FormatException {
      // A crash can cut an appended line inside a multi-byte character. Only
      // that last line may be dropped; a legacy file is never appended to.
      final end = bytes.lastIndexOf(0x0A) + 1;
      if (end == 0 || bytes.first == 0x5B) rethrow;
      text = utf8.decode(bytes.sublist(0, end));
      torn = true;
    }
    if (text.trim().isEmpty) {
      _needsRewrite = torn;
      _live = live;
      return const [];
    }
    if (text.trimLeft().startsWith('[')) {
      _needsRewrite = true;
      final items = _loadLegacy(text, live);
      _live = live;
      return items;
    }
    final rows = text.split('\n');
    _needsRewrite = torn || !text.endsWith('\n');
    // The last object parsed per id, so live rows are not parsed twice.
    final parsed = <String, Mutation>{};
    for (var i = 0; i < rows.length; i++) {
      if (rows[i].trim().isEmpty) continue;
      final Object? row;
      try {
        row = jsonDecode(rows[i]);
      } on FormatException {
        if (rows.skip(i + 1).every((r) => r.trim().isEmpty)) {
          _needsRewrite = true; // torn tail from a crash
          break;
        }
        throw FormatException('Corrupt line ${i + 1} in ${file.path}');
      }
      _apply(row, live, parsed);
      _lines++;
    }
    _live = live;
    return [
      for (final e in live.entries) _remember(parsed[e.key]!, e.value),
    ];
  }

  List<Mutation> _loadLegacy(String text, Map<String, String> live) {
    final items = decodeMutations(text, file.path);
    for (final item in items) {
      live[item.id] = jsonEncode(item.toJson());
    }
    return items;
  }

  void _apply(
    Object? row,
    Map<String, String> live,
    Map<String, Mutation> parsed,
  ) {
    switch (row) {
      case {'put': final Map<String, Object?> json}:
        final mutation = Mutation.fromJson(json);
        live[mutation.id] = jsonEncode(mutation.toJson());
        parsed[mutation.id] = mutation;
      case {'del': final String id}:
        live.remove(id);
      default:
        throw FormatException('Malformed log entry in ${file.path}: $row');
    }
  }

  /// Keeps the encoded form of [mutation]. A nested payload can be changed in
  /// place, so only flat ones are remembered.
  Mutation _remember(Mutation mutation, String encoded) {
    final flat = mutation.payload.values.every(
      (v) => v == null || v is String || v is num || v is bool,
    );
    if (flat) _encoded[mutation] = encoded;
    return mutation;
  }

  /// Encodes [mutation], reusing the last result for the same object.
  String _encode(Mutation mutation) {
    final known = _encoded[mutation];
    if (known != null) return known;
    final encoded = jsonEncode(mutation.toJson());
    _remember(mutation, encoded);
    return encoded;
  }

  @override
  Future<void> save(List<Mutation> mutations) {
    final next = {for (final m in mutations) m.id: _encode(m)};
    final run = _serial.then((_) => _save(next));
    _serial = run.then((_) {}, onError: (Object _) {});
    return run;
  }

  /// Rewrites the log with one line per live mutation.
  Future<void> compact() {
    final run = _serial.then((_) async {
      if (_live == null) await load();
      await _rewrite(_live!);
    });
    _serial = run.then((_) {}, onError: (Object _) {});
    return run;
  }

  Future<void> _save(Map<String, String> next) async {
    final live = _live;
    if (live == null || _needsRewrite || !_isAppendable(live, next)) {
      return _rewrite(next);
    }
    final rows = [
      for (final id in live.keys)
        if (!next.containsKey(id)) jsonEncode({'del': id}),
      for (final e in next.entries)
        if (live[e.key] != e.value) '{"put":${e.value}}',
    ];
    if (rows.isEmpty) return;
    try {
      await file.writeAsString(
        '${rows.join('\n')}\n',
        mode: FileMode.append,
        flush: true,
      );
    } on FileSystemException {
      _needsRewrite = true; // the file may now end in a partial line
      rethrow;
    }
    _live = next;
    _lines += rows.length;
    if (_lines > 2 * next.length + compactAfter) await _rewrite(next);
  }

  /// Replaying deletes and puts only yields [next] if the survivors keep
  /// their order and every new mutation comes after them.
  bool _isAppendable(Map<String, String> live, Map<String, String> next) {
    final survivors = live.keys.where(next.containsKey).toList();
    final ids = next.keys.toList();
    if (ids.length < survivors.length) return false;
    for (var i = 0; i < survivors.length; i++) {
      if (ids[i] != survivors[i]) return false;
    }
    return ids.skip(survivors.length).every((id) => !live.containsKey(id));
  }

  Future<void> _rewrite(Map<String, String> live) async {
    await file.parent.create(recursive: true);
    final temp = File('${file.path}.tmp');
    try {
      await temp.writeAsString(
        [for (final v in live.values) '{"put":$v}\n'].join(),
        flush: true,
      );
      await temp.rename(file.path);
    } on FileSystemException {
      if (await temp.exists()) await temp.delete();
      rethrow;
    }
    _live = Map.of(live);
    _lines = live.length;
    _needsRewrite = false;
  }
}
