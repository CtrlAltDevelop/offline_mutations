import 'dart:async';

import 'package:flutter/foundation.dart';
import 'package:offline_mutations/offline_mutations.dart';

/// The notes the demo lets you edit. Each one is its own ordering group.
const noteKeys = ['note:1', 'note:2', 'note:3'];

/// What happened, for coloring the activity log.
enum LogKind { queued, sent, failed, dropped, info }

/// One line of the activity log.
class LogEntry {
  /// Creates a log line stamped with the current time.
  LogEntry(this.kind, this.message) : time = DateTime.now();

  /// Category of the event.
  final LogKind kind;

  /// What happened.
  final String message;

  /// When it happened.
  final DateTime time;
}

/// Wires an [OfflineQueue] to a fake server so the pages have something to
/// show. Nothing here is specific to the UI: copy it as a starting point.
class DemoController extends ChangeNotifier {
  /// [latency] is how long the fake server takes per request.
  DemoController({this.latency = const Duration(milliseconds: 700)});

  /// Simulated round-trip time of the fake server.
  final Duration latency;

  late final OfflineQueue _queue = OfflineQueue(
    // In-memory so the demo also runs on the web. Use JsonFileMutationStore
    // from package:offline_mutations/io.dart on mobile and desktop.
    store: InMemoryMutationStore(),
    handler: _send,
    maxAttempts: 3,
    onDropped: _onDropped,
  );

  bool _online = false;
  bool _serverRejects = false;
  bool _flushing = false;
  bool _disposed = false;
  int _titleCounter = 0;
  List<Mutation> _pending = const [];
  List<LogEntry> _log = const [];
  Map<String, MutationState> _states = const {};
  Map<String, List<String>> _server = const {};
  final _seenKeys = <String>{};

  /// Whether the fake network is reachable.
  bool get online => _online;

  /// Whether the fake server answers every request with a 422.
  bool get serverRejects => _serverRejects;

  /// Whether a flush is running.
  bool get flushing => _flushing;

  /// Mutations still waiting to be sent.
  List<Mutation> get pending => _pending;

  /// What holds each pending mutation back, by id.
  Map<String, MutationState> get states => _states;

  /// Newest-first activity log.
  List<LogEntry> get log => _log;

  /// What the fake server has applied so far, per note, in arrival order.
  Map<String, List<String>> get server => _server;

  /// Goes online or offline. Coming online flushes the queue.
  Future<void> setOnline(bool value) async {
    if (_online == value) return;
    _online = value;
    _addLog(LogKind.info, value ? 'Back online' : 'Went offline');
    if (value) await flush();
  }

  /// Makes the fake server reject every request with a 422.
  void setServerRejects(bool value) {
    _serverRejects = value;
    _notify();
  }

  /// Queues a mutation of [type] for the note [entityKey].
  Future<void> enqueue(String entityKey, String type) async {
    final title = 'Title ${++_titleCounter}';
    final mutation = await _queue.enqueue(
      type: type,
      entityKey: entityKey,
      payload: {'title': title},
    );
    _addLog(LogKind.queued, '$type $entityKey (key ${_short(mutation.id)})');
    await _refresh();
  }

  /// Moves the pending mutation [id] ahead of the others of its note.
  Future<void> sendFirst(String id) async {
    final highest = _pending.fold(0, (p, m) => m.priority > p ? m.priority : p);
    await _queue.update(id, priority: highest + 1);
    await _refresh();
  }

  /// Tries to send everything pending.
  Future<void> flush() async {
    if (_flushing) {
      // Joining a running flush is safe: the queue shares one run.
      return _queue.flush();
    }
    _flushing = true;
    _notify();
    try {
      await _queue.flush();
    } finally {
      _flushing = false;
      await _refresh();
    }
  }

  Future<void> _send(Mutation mutation) async {
    await Future<void>.delayed(latency);
    if (!_online) {
      _addLog(
        LogKind.failed,
        '${mutation.type} ${mutation.entityKey}: offline '
        '(attempt ${mutation.attempts + 1})',
      );
      throw Exception('offline');
    }
    // Maps the status to PermanentFailure, ConflictException or a retry.
    if (_serverRejects) throwForStatus(422, body: 'rejected');

    // A real server would dedupe on the Idempotency-Key header like this.
    if (_seenKeys.add(mutation.id)) {
      _server = {
        ..._server,
        mutation.entityKey: [...?_server[mutation.entityKey], mutation.type],
      };
    }
    _addLog(LogKind.sent, '${mutation.type} ${mutation.entityKey}');
    // The queue removes the mutation right after this returns.
    unawaited(Future<void>.delayed(const Duration(milliseconds: 50), _refresh));
  }

  void _onDropped(Mutation mutation, Object error) {
    _addLog(
      LogKind.dropped,
      'Gave up on ${mutation.type} ${mutation.entityKey}: $error',
    );
    unawaited(_refresh());
  }

  Future<void> _refresh() async {
    final pending = await _queue.pending;
    _states = {for (final m in pending) m.id: ?await _queue.stateOf(m.id)};
    _pending = pending;
    _notify();
  }

  void _addLog(LogKind kind, String message) {
    _log = [LogEntry(kind, message), ..._log.take(199)];
    _notify();
  }

  String _short(String id) => id.length <= 8 ? id : id.substring(id.length - 8);

  void _notify() {
    if (!_disposed) notifyListeners();
  }

  @override
  void dispose() {
    _disposed = true;
    super.dispose();
  }
}
