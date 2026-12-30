import 'dart:async';
import 'dart:convert';
import 'dart:io';

import 'package:offline_mutations/io.dart';
import 'package:offline_mutations/offline_mutations.dart';
import 'package:test/test.dart';

/// Holds every save until [open] completes.
class GatedStore implements MutationStore {
  final _inner = InMemoryMutationStore();
  Completer<void>? gate;

  @override
  Future<List<Mutation>> load() => _inner.load();

  @override
  Future<void> save(List<Mutation> mutations) async {
    await gate?.future;
    await _inner.save(mutations);
  }
}

class FailingLoadStore implements MutationStore {
  bool fail = true;

  @override
  Future<List<Mutation>> load() async =>
      fail ? throw const FormatException('unreadable') : const [];

  @override
  Future<void> save(List<Mutation> mutations) async {}
}

Mutation mutation(String id) => Mutation(id: id, entityKey: id, type: 't');

void main() {
  late Directory dir;
  late File file;

  setUp(() async {
    dir = await Directory.systemTemp.createTemp('om');
    file = File('${dir.path}/q');
  });
  tearDown(() => dir.delete(recursive: true));

  test('a merge keeps the dependencies of the newer mutation', () async {
    final queue = OfflineQueue(
      store: InMemoryMutationStore(),
      handler: (m) async {},
    );
    await queue.enqueue(type: 't', entityKey: 'e', id: 'a', mergeKey: 'k');
    final merged = await queue.enqueue(
      type: 't',
      entityKey: 'e',
      mergeKey: 'k',
      dependsOn: ['p', 'a'],
    );

    expect(merged.dependsOn, ['p']);
  });

  test('a merge never closes a cycle through a shared dependency', () async {
    final queue = OfflineQueue(
      store: InMemoryMutationStore(),
      handler: (m) async {},
    );
    Future<void> add(String id, List<String> dependsOn) => queue.enqueue(
          type: 't',
          entityKey: id,
          id: id,
          dependsOn: dependsOn,
        );
    await queue.enqueue(type: 't', entityKey: 'e', id: 'a', mergeKey: 'k');
    await add('r', ['a']);
    await add('p', ['r']);
    await add('q', ['r']);

    final merged = await queue.enqueue(
      type: 't',
      entityKey: 'e',
      mergeKey: 'k',
      dependsOn: ['p', 'q'],
    );

    expect(merged.dependsOn, isEmpty);
  });

  test('waitFor asked right after the send does not hang', () async {
    var reject = true;
    final dead = GatedStore();
    final queue = OfflineQueue(
      store: InMemoryMutationStore(),
      deadLetterStore: dead,
      handler: (m) async {
        if (reject) throw const PermanentFailure('no');
      },
    );
    await queue.enqueue(type: 't', entityKey: 'e', id: 'a');
    await queue.flush();
    reject = false;
    await queue.enqueue(type: 't', entityKey: 'e', id: 'a');
    dead.gate = Completer<void>();
    final sent = queue.events.firstWhere((e) => e.type == QueueEventType.sent);
    final flush = queue.flush();
    await sent;

    final outcome = queue.waitFor('a');
    expect(
      await outcome.timeout(const Duration(seconds: 1)),
      MutationOutcome.notPending,
    );
    dead.gate!.complete();
    await flush;
  });

  test('watchPending recovers after a failed load', () async {
    final store = FailingLoadStore();
    final queue = OfflineQueue(store: store, handler: (m) async {});
    final seen = <int>[];
    final errors = <Object>[];
    final watch = queue
        .watchPending()
        .listen((items) => seen.add(items.length), onError: errors.add);
    await pumpEventQueue();
    store.fail = false;
    await queue.enqueue(type: 't', entityKey: 'e');
    await pumpEventQueue();

    expect(errors, hasLength(1));
    expect(seen.last, 1);
    await watch.cancel();
  });

  test('auto retry never asks for a timer a browser would overflow', () async {
    final delays = <Duration>[];
    await runZoned(
      () async {
        final queue = OfflineQueue(
          store: InMemoryMutationStore(),
          handler: (m) async => throw const RetryLater(Duration(days: 60)),
        );
        await queue.enqueue(type: 't', entityKey: 'e');
        final auto = queue.startAutoRetry();
        await queue.flush();
        await pumpEventQueue();
        await auto.stop();
      },
      zoneSpecification: ZoneSpecification(
        createTimer: (self, parent, zone, duration, callback) {
          delays.add(duration);
          return parent.createTimer(zone, duration, callback);
        },
      ),
    );

    expect(delays.where((d) => d > Duration.zero), [const Duration(days: 1)]);
  });

  test('a mutation being dropped is not merged into', () async {
    final dead = GatedStore()..gate = Completer<void>();
    var now = DateTime.utc(2026);
    final queue = OfflineQueue(
      store: InMemoryMutationStore(),
      deadLetterStore: dead,
      ttl: const Duration(hours: 1),
      clock: () => now,
      handler: (m) async {},
    );
    await queue.enqueue(type: 't', entityKey: 'e', id: 'a', mergeKey: 'k');
    now = now.add(const Duration(hours: 2));
    final flush = queue.flush();
    await Future<void>.delayed(Duration.zero);

    final next = await queue.enqueue(
      type: 't',
      entityKey: 'e',
      id: 'b',
      mergeKey: 'k',
    );
    dead.gate!.complete();
    await flush;

    expect(next.id, 'b');
  });

  test('a conflict resolution with another id still replaces', () async {
    final sent = <Object?>[];
    final queue = OfflineQueue(
      store: InMemoryMutationStore(),
      handler: (m) async {
        sent.add(m.payload['v']);
        if (m.payload['v'] == 1) throw const ConflictException();
      },
      conflictResolver: (m, _) =>
          Mutation(id: 'other', entityKey: 'e', type: 't', payload: {'v': 2}),
    );
    await queue.enqueue(type: 't', entityKey: 'e', id: 'a', payload: {'v': 1});
    await queue.flush();
    await queue.flush();

    expect(sent, [1, 2]);
    expect(await queue.pending, isEmpty);
  });

  test('a dependency that was enqueued again is waited for', () async {
    var reject = true;
    final sent = <String>[];
    final queue = OfflineQueue(
      store: InMemoryMutationStore(),
      handler: (m) async {
        if (reject) throw const PermanentFailure('no');
        sent.add(m.id);
      },
    );
    await queue.enqueue(type: 't', entityKey: 'p', id: 'p');
    await queue.flush();
    reject = false;
    await queue.enqueue(type: 't', entityKey: 'p', id: 'p');
    await queue.enqueue(type: 't', entityKey: 'c', id: 'c', dependsOn: ['p']);
    await queue.flush();

    expect(sent, ['p', 'c']);
  });

  test('wrongly typed optional fields throw FormatException', () {
    final json = mutation('a').toJson();
    for (final bad in <String, Object>{
      'priority': 'high',
      'dependsOn': [1],
      'mergeKey': 2,
      'lastError': 3,
    }.entries) {
      expect(
        () => Mutation.fromJson({...json, bad.key: bad.value}),
        throwsFormatException,
        reason: bad.key,
      );
    }
  });

  test('a log torn inside a multi-byte character still loads', () async {
    final good = jsonEncode({'put': mutation('a').toJson()});
    await file.writeAsBytes([
      ...utf8.encode('$good\n{"put":{"id":"'),
      utf8.encode('س').first,
    ]);
    final store = AppendLogMutationStore(file);

    expect((await store.load()).single.id, 'a');
  });

  test('invalid bytes throw FormatException', () async {
    for (final bytes in [
      [0xff, 0xfe],
      [0x5b, 0xff, 0x5d],
    ]) {
      await file.writeAsBytes(bytes);
      expect(AppendLogMutationStore(file).load(), throwsFormatException);
      await expectLater(
        JsonFileMutationStore(file).load(),
        throwsFormatException,
      );
    }
  });

  test('a save right after another never writes concurrently', () async {
    final store = JsonFileMutationStore(file);
    final first = store.save([mutation('a')]);
    late Future<void> third;
    final chained = first.then((_) {
      third = store.save([mutation('c')]);
    });
    final second = store.save([mutation('b')]);

    await chained;
    await Future.wait([second, third]);
    expect((await store.load()).single.id, 'c');
  });

  test('trigger stream errors reach onError', () async {
    final trigger = StreamController<Object?>();
    final errors = <Object>[];
    final auto = AutoFlush(
      () async {},
      trigger: trigger.stream,
      onError: (e, _) => errors.add(e),
    );
    trigger.addError('boom');
    await Future<void>.delayed(Duration.zero);

    expect(errors, ['boom']);
    await auto.stop();
  });
}
