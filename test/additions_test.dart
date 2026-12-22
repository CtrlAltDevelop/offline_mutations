import 'dart:async';
import 'dart:io';
import 'dart:math';

import 'package:offline_mutations/io.dart';
import 'package:offline_mutations/offline_mutations.dart';
import 'package:test/test.dart';

/// Counts saves and can be told to fail them.
class CountingStore implements MutationStore {
  final _inner = InMemoryMutationStore();
  int saves = 0;
  bool failSaves = false;

  @override
  Future<List<Mutation>> load() => _inner.load();

  @override
  Future<void> save(List<Mutation> mutations) async {
    if (failSaves) throw const FileSystemException('disk full');
    saves++;
    await _inner.save(mutations);
  }
}

void main() {
  late CountingStore store;
  late List<String> sent;
  final start = DateTime.utc(2026);

  setUp(() {
    store = CountingStore();
    sent = [];
  });

  OfflineQueue build({
    Future<void> Function(Mutation)? handler,
    Duration? handlerTimeout,
    int? deadLetterLimit,
    int maxAttempts = 5,
  }) =>
      OfflineQueue(
        store: store,
        handler: handler ?? (m) async => sent.add(m.id),
        handlerTimeout: handlerTimeout,
        deadLetterLimit: deadLetterLimit,
        maxAttempts: maxAttempts,
        clock: () => start,
      );

  Future<Mutation> add(
    OfflineQueue queue,
    String id, {
    String? entity,
    List<String> dependsOn = const [],
  }) =>
      queue.enqueue(
        type: 't',
        entityKey: entity ?? id,
        id: id,
        dependsOn: dependsOn,
      );

  Future<List<String>> ids(Future<List<Mutation>> list) async => [
        for (final m in await list) m.id,
      ];

  group('cancel', () {
    test('removes by id together with what depends on it', () async {
      final queue = build();
      await add(queue, 'a');
      await add(queue, 'b', dependsOn: ['a']);
      await add(queue, 'c', dependsOn: ['b']);
      await add(queue, 'd');

      final removed = await queue.cancel(id: 'a');

      expect(removed.map((m) => m.id), ['a', 'b', 'c']);
      expect(await ids(queue.pending), ['d']);
      expect(await queue.deadLetters, isEmpty);
    });

    test('removes a whole entity and ignores unknown ids', () async {
      final queue = build();
      await add(queue, 'a', entity: 'e');
      await add(queue, 'b', entity: 'e');
      await add(queue, 'c');

      expect(await queue.cancel(entityKey: 'e'), hasLength(2));
      expect(await queue.cancel(id: 'nope'), isEmpty);
      expect(await ids(queue.pending), ['c']);
    });

    test('leaves a mutation that is being sent', () async {
      final gate = Completer<void>();
      final queue = build(handler: (m) => gate.future);
      await add(queue, 'a', entity: 'e');
      final flush = queue.flush();
      await Future<void>.delayed(Duration.zero);

      expect(await queue.cancel(id: 'a'), isEmpty);

      gate.complete();
      await flush;
    });

    test('needs exactly one selector', () {
      expect(build().cancel(), throwsArgumentError);
      expect(build().cancel(id: 'a', entityKey: 'e'), throwsArgumentError);
    });
  });

  test('pause holds sends until resume', () async {
    final queue = build();
    await add(queue, 'a');

    queue.pause();
    await queue.flush();
    expect(sent, isEmpty);
    expect(queue.isPaused, isTrue);
    expect((await queue.currentStatus()).isPaused, isTrue);

    queue.resume();
    await queue.flush();
    expect(sent, ['a']);
  });

  test('pausing during a flush stops further sends', () async {
    late final OfflineQueue queue;
    queue = build(
      handler: (m) async {
        sent.add(m.id);
        queue.pause();
      },
    );
    await add(queue, 'a', entity: 'e');
    await add(queue, 'b', entity: 'e');

    final result = await queue.flushWithResult();

    expect(sent, ['a']);
    expect(result.pending, 1);
  });

  test('events report what happens to each mutation', () async {
    final queue = build(
      handler: (m) async {
        if (m.id == 'bad') throw const PermanentFailure('422');
        if (m.id == 'slow') throw Exception('down');
      },
    );
    final seen = <String>[];
    queue.events.listen((e) => seen.add('${e.type.name} ${e.mutation.id}'));
    await queue.enqueue(type: 't', entityKey: 'm', id: 'm', mergeKey: 'k');
    await queue.enqueue(type: 't', entityKey: 'm', mergeKey: 'k');
    await add(queue, 'bad');
    await add(queue, 'slow');
    await queue.flush();
    await queue.retryDeadLetter('bad');
    await queue.cancel(id: 'slow');
    await queue.dispose();

    expect(
      seen,
      containsAll([
        'enqueued m',
        'merged m',
        'sent m',
        'dropped bad',
        'failed slow',
        'revived bad',
        'cancelled slow',
      ]),
    );
  });

  test('flushWithResult returns a summary', () async {
    final queue = build(
      handler: (m) async {
        if (m.id == 'bad') throw const PermanentFailure('422');
        if (m.id == 'down') throw Exception('down');
      },
    );
    await add(queue, 'ok');
    await add(queue, 'bad');
    await add(queue, 'down');

    final result = await queue.flushWithResult();

    expect(result.sent, 1);
    expect(result.failed, 1);
    expect(result.dropped, 1);
    expect(result.pending, 1);
  });

  group('enqueueAll', () {
    test('stores all drafts with one save', () async {
      final queue = build();

      final added = await queue.enqueueAll(const [
        MutationDraft(type: 't', entityKey: 'e', id: 'a'),
        MutationDraft(type: 't', entityKey: 'e', id: 'b', mergeKey: 'k'),
        MutationDraft(type: 't', entityKey: 'e', id: 'c', mergeKey: 'k'),
        MutationDraft(type: 't', entityKey: 'e', id: 'a'),
      ]);

      expect(added.map((m) => m.id), ['a', 'b', 'b', 'a']);
      expect(await ids(store.load()), ['a', 'b']);
      expect(store.saves, 1);
    });

    test('stores none when the save fails', () async {
      final queue = build();
      store.failSaves = true;

      await expectLater(
        queue.enqueueAll(const [
          MutationDraft(type: 't', entityKey: 'e'),
          MutationDraft(type: 't', entityKey: 'f'),
        ]),
        throwsA(isA<FileSystemException>()),
      );

      expect(await queue.pending, isEmpty);
    });
  });

  test('handlerTimeout makes a stuck send a retryable failure', () async {
    final queue = build(
      handler: (m) => Completer<void>().future,
      handlerTimeout: const Duration(milliseconds: 10),
    );
    await add(queue, 'a');

    final result = await queue.flushWithResult();

    expect(result.failed, 1);
    expect(
      (await queue.pending).single.lastError,
      contains('TimeoutException'),
    );
  });

  test('jitter shortens the delay within its fraction', () {
    final policy = BackoffPolicy(
      base: const Duration(seconds: 10),
      jitter: 0.5,
      random: Random(1),
    );

    final delays = [for (var i = 0; i < 20; i++) policy.delayFor(1)];

    expect(delays.toSet().length, greaterThan(1));
    for (final delay in delays) {
      expect(delay.inMilliseconds, inInclusiveRange(5000, 10000));
    }
  });

  test('RetryLater sets retryAt even without a backoff policy', () async {
    final queue = build(
      handler: (m) async => throw const RetryLater(Duration(seconds: 30)),
    );
    await add(queue, 'a');

    await queue.flush();
    await queue.flush();

    final left = (await queue.pending).single;
    expect(left.retryAt, start.add(const Duration(seconds: 30)));
    expect(left.attempts, 1);
  });

  test('retryAllDeadLetters revives the ones matching the filter', () async {
    final queue = build(
      handler: (m) async => throw const PermanentFailure('422'),
    );
    await add(queue, 'a');
    await add(queue, 'b');
    await queue.flush();

    expect(await queue.retryAllDeadLetters(where: (m) => m.id == 'b'), 1);
    expect(await ids(queue.pending), ['b']);
    expect(await ids(queue.deadLetters), ['a']);
    expect(await queue.retryAllDeadLetters(), 1);
    expect(await queue.deadLetters, isEmpty);
  });

  test('deadLetterLimit keeps the newest and drops dependents', () async {
    final dropped = <String>[];
    final queue = OfflineQueue(
      store: store,
      deadLetterLimit: 1,
      onDropped: (m, _) => dropped.add(m.id),
      handler: (m) async => throw const PermanentFailure('422'),
    );
    await add(queue, 'a', entity: 'e');
    await add(queue, 'b', entity: 'e');
    await add(queue, 'c', entity: 'f', dependsOn: ['a']);

    await queue.flush();

    expect(await queue.deadLetters, hasLength(1));
    expect(await queue.pending, isEmpty);
    expect(dropped, unorderedEquals(['a', 'b', 'c']));
  });

  test('clearDeadLetters dead-letters dependents', () async {
    final queue = build(
      handler: (m) async => throw const PermanentFailure('422'),
    );
    await add(queue, 'p');
    await queue.flush();
    await add(queue, 'c', dependsOn: ['p']);

    await queue.clearDeadLetters();

    expect(await ids(queue.deadLetters), ['c']);
    expect(await queue.pending, isEmpty);
  });

  test('AppendLog still persists a nested payload changed in place', () async {
    final dir = Directory.systemTemp.createTempSync('om_test');
    addTearDown(() => dir.deleteSync(recursive: true));
    final log = AppendLogMutationStore(File('${dir.path}/q.log'));
    final tags = <String>['a'];
    final items = [
      Mutation(id: '1', entityKey: 'e', type: 't', payload: {'tags': tags}),
    ];
    await log.save(items);
    tags.add('b');

    await log.save(items);

    final loaded = await AppendLogMutationStore(log.file).load();
    expect(loaded.single.payload['tags'], ['a', 'b']);
  });
}
