import 'dart:async';
import 'dart:io';

import 'package:offline_mutations/io.dart';
import 'package:offline_mutations/offline_mutations.dart';
import 'package:test/test.dart';

void main() {
  late InMemoryMutationStore store;
  late List<String> sent;
  late DateTime clock;

  setUp(() {
    store = InMemoryMutationStore();
    sent = [];
    clock = DateTime.utc(2026);
  });

  OfflineQueue build({
    Future<void> Function(Mutation)? handler,
    BackoffPolicy? backoff,
    int maxAttempts = 5,
    MutationStore? deadLetterStore,
  }) =>
      OfflineQueue(
        store: store,
        handler: handler ??
            (m) async {
              sent.add(m.type);
            },
        backoff: backoff,
        maxAttempts: maxAttempts,
        deadLetterStore: deadLetterStore,
        clock: () => clock,
      );

  group('BackoffPolicy', () {
    test('doubles the delay per attempt and caps at max', () {
      const policy = BackoffPolicy(
        base: Duration(seconds: 1),
        max: Duration(seconds: 5),
      );
      expect(policy.delayFor(1), const Duration(seconds: 1));
      expect(policy.delayFor(2), const Duration(seconds: 2));
      expect(policy.delayFor(3), const Duration(seconds: 4));
      expect(policy.delayFor(4), const Duration(seconds: 5));
      expect(policy.delayFor(100), const Duration(seconds: 5));
    });
  });

  group('backoff in the queue', () {
    test(
      'skips a failed mutation until its retry time, then resends',
      () async {
        var fail = true;
        final queue = build(
          backoff: const BackoffPolicy(base: Duration(seconds: 10)),
          handler: (m) async {
            sent.add(m.type);
            if (fail) throw Exception('down');
          },
        );
        await queue.enqueue(type: 'a', entityKey: 'x');
        await queue.flush();
        expect(sent, ['a']);
        expect(
          (await queue.pending).single.retryAt,
          clock.add(const Duration(seconds: 10)),
        );
        expect(await queue.nextRetryAt, clock.add(const Duration(seconds: 10)));

        fail = false;
        await queue.flush(); // too early
        expect(sent, ['a']);

        clock = clock.add(const Duration(seconds: 10));
        await queue.flush();
        expect(sent, ['a', 'a']);
        expect(await queue.pending, isEmpty);
      },
    );

    test('later mutations of the entity wait for the backoff', () async {
      final queue = build(
        backoff: const BackoffPolicy(base: Duration(seconds: 10)),
        handler: (m) async {
          sent.add(m.type);
          if (m.type == 'a') throw Exception('down');
        },
      );
      await queue.enqueue(type: 'a', entityKey: 'x');
      await queue.enqueue(type: 'b', entityKey: 'x');
      await queue.flush();
      await queue.flush();
      expect(sent, ['a']);
    });
  });

  group('dead-letter queue', () {
    test('keeps dropped mutations with the last error', () async {
      final queue = build(
        handler: (m) async => throw const PermanentFailure('bad input'),
      );
      await queue.enqueue(type: 'a', entityKey: 'x', id: '1');
      await queue.flush();

      final dead = await queue.deadLetters;
      expect(dead.single.id, '1');
      expect(dead.single.lastError, contains('bad input'));
      expect(await queue.pending, isEmpty);
    });

    test('also stores mutations that exhausted maxAttempts', () async {
      final queue = build(
        maxAttempts: 2,
        handler: (m) async => throw Exception('down'),
      );
      await queue.enqueue(type: 'a', entityKey: 'x', id: '1');
      await queue.flush();
      await queue.flush();
      expect((await queue.deadLetters).single.attempts, 2);
    });

    test('retryDeadLetter requeues with a fresh attempt count', () async {
      var fail = true;
      final queue = build(
        handler: (m) async {
          if (fail) throw const PermanentFailure('nope');
          sent.add(m.type);
        },
      );
      await queue.enqueue(type: 'a', entityKey: 'x', id: '1');
      await queue.flush();

      fail = false;
      expect(await queue.retryDeadLetter('1'), isTrue);
      expect(await queue.deadLetters, isEmpty);
      await queue.flush();
      expect(sent, ['a']);
      expect(await queue.retryDeadLetter('missing'), isFalse);
    });

    test('discardDeadLetter and clearDeadLetters remove entries', () async {
      final queue = build(
        handler: (m) async => throw const PermanentFailure('nope'),
      );
      for (final id in ['1', '2', '3']) {
        await queue.enqueue(type: 'a', entityKey: id, id: id);
      }
      await queue.flush();
      expect(await queue.discardDeadLetter('1'), isTrue);
      expect(await queue.deadLetters, hasLength(2));
      await queue.clearDeadLetters();
      expect(await queue.deadLetters, isEmpty);
    });

    test('persists in the given deadLetterStore', () async {
      final deadStore = InMemoryMutationStore();
      final queue = build(
        deadLetterStore: deadStore,
        handler: (m) async => throw const PermanentFailure('nope'),
      );
      await queue.enqueue(type: 'a', entityKey: 'x', id: '1');
      await queue.flush();
      expect((await deadStore.load()).single.id, '1');
    });
  });

  group('priority and dependencies', () {
    test('higher priority goes first within an entity', () async {
      final queue = build();
      await queue.enqueue(type: 'low', entityKey: 'x');
      await queue.enqueue(type: 'high', entityKey: 'x', priority: 5);
      await queue.flush();
      expect(sent, ['high', 'low']);
    });

    test('equal priorities keep enqueue order', () async {
      final queue = build();
      await queue.enqueue(type: 'a', entityKey: 'x');
      await queue.enqueue(type: 'b', entityKey: 'x');
      await queue.flush();
      expect(sent, ['a', 'b']);
    });

    test('a dependency on another entity is sent first', () async {
      final queue = build();
      await queue.enqueue(type: 'child', entityKey: 'b', dependsOn: ['p']);
      await queue.enqueue(type: 'parent', entityKey: 'a', id: 'p');
      await queue.flush();
      expect(sent, ['parent', 'child']);
    });

    test('dependent waits while its dependency keeps failing', () async {
      final queue = build(
        handler: (m) async {
          sent.add(m.type);
          if (m.type == 'parent') throw Exception('down');
        },
      );
      await queue.enqueue(type: 'parent', entityKey: 'a', id: 'p');
      await queue.enqueue(type: 'child', entityKey: 'b', dependsOn: ['p']);
      await queue.flush();
      expect(sent, ['parent']);
      expect(await queue.pending, hasLength(2));
    });

    test('dependent is dead-lettered when its dependency is', () async {
      final queue = build(
        handler: (m) async {
          sent.add(m.type);
          if (m.type == 'parent') throw const PermanentFailure('bad');
        },
      );
      await queue.enqueue(type: 'parent', entityKey: 'a', id: 'p');
      await queue.enqueue(
        type: 'child',
        entityKey: 'b',
        id: 'c',
        dependsOn: ['p'],
      );
      await queue.flush();
      expect(sent, ['parent']);
      final dead = await queue.deadLetters;
      expect(dead.map((m) => m.id), ['p', 'c']);
      expect(dead.last.lastError, contains('p'));
    });

    test('unknown dependencies are treated as already done', () async {
      final queue = build();
      await queue.enqueue(type: 'a', entityKey: 'x', dependsOn: ['gone']);
      await queue.flush();
      expect(sent, ['a']);
    });
  });

  group('merge', () {
    test(
      'same mergeKey replaces the pending payload and keeps the slot',
      () async {
        final queue = build();
        final first = await queue.enqueue(
          type: 'rename',
          entityKey: 'x',
          mergeKey: 'rename',
          payload: {'title': 'a'},
        );
        await queue.enqueue(type: 'other', entityKey: 'x');
        final second = await queue.enqueue(
          type: 'rename',
          entityKey: 'x',
          mergeKey: 'rename',
          payload: {'title': 'b'},
        );
        expect(second.id, first.id);
        final pending = await queue.pending;
        expect(pending.map((m) => m.type), ['rename', 'other']);
        expect(pending.first.payload, {'title': 'b'});
      },
    );

    test('mergePayload combines old and new', () async {
      final queue = build();
      await queue.enqueue(
        type: 'patch',
        entityKey: 'x',
        mergeKey: 'p',
        payload: {'a': 1},
      );
      await queue.enqueue(
        type: 'patch',
        entityKey: 'x',
        mergeKey: 'p',
        payload: {'b': 2},
        mergePayload: (old, incoming) => {...old, ...incoming},
      );
      expect((await queue.pending).single.payload, {'a': 1, 'b': 2});
    });

    test('different entities never merge', () async {
      final queue = build();
      await queue.enqueue(type: 't', entityKey: 'x', mergeKey: 'k');
      await queue.enqueue(type: 't', entityKey: 'y', mergeKey: 'k');
      expect(await queue.pending, hasLength(2));
    });

    test('a mutation being sent is not merged into', () async {
      final gate = Completer<void>();
      final queue = build(
        handler: (m) async {
          sent.add(m.type);
          await gate.future;
        },
      );
      await queue.enqueue(type: 't', entityKey: 'x', mergeKey: 'k');
      final flushing = queue.flush();
      await Future<void>.delayed(Duration.zero);
      await queue.enqueue(type: 't', entityKey: 'x', mergeKey: 'k');
      final again = queue.flush(); // picks up the second one after the first
      gate.complete();
      await Future.wait([flushing, again]);
      expect(sent, ['t', 't']);
    });
  });

  group('status stream', () {
    test('reports pending, flushing and dead-letter counts', () async {
      final queue = build(
        handler: (m) async {
          if (m.type == 'bad') throw const PermanentFailure('x');
        },
      );
      final seen = <QueueStatus>[];
      final sub = queue.status.listen(seen.add);

      await queue.enqueue(type: 'ok', entityKey: 'a');
      await queue.enqueue(type: 'bad', entityKey: 'b');
      await queue.flush();
      await Future<void>.delayed(Duration.zero);
      await sub.cancel();

      expect(seen.first.pending, 1);
      expect(seen.any((s) => s.isFlushing), isTrue);
      expect(seen.last.isFlushing, isFalse);
      expect(seen.last.pending, 0);
      expect(seen.last.deadLetters, 1);
      await queue.dispose();
    });

    test('currentStatus reflects the queue now', () async {
      final queue = build();
      await queue.enqueue(type: 'a', entityKey: 'x');
      final status = await queue.currentStatus();
      expect(status.pending, 1);
      expect(status.isFlushing, isFalse);
    });
  });

  group('JsonFileMutationStore batching', () {
    late Directory dir;
    setUp(() => dir = Directory.systemTemp.createTempSync('om_test'));
    tearDown(() => dir.deleteSync(recursive: true));

    Mutation m(String id) => Mutation(id: id, entityKey: 'e', type: 't');

    test('concurrent saves end with the latest list on disk', () async {
      final file = File('${dir.path}/q.json');
      final s = JsonFileMutationStore(file);
      await Future.wait([
        for (var i = 1; i <= 20; i++)
          s.save([for (var j = 0; j < i; j++) m('$j')]),
      ]);
      expect(await s.load(), hasLength(20));
      expect(File('${file.path}.tmp').existsSync(), isFalse);
    });

    test('new fields survive a round trip', () async {
      final s = JsonFileMutationStore(File('${dir.path}/q.json'));
      final original = Mutation(
        id: '1',
        entityKey: 'e',
        type: 't',
        priority: 3,
        dependsOn: const ['0'],
        mergeKey: 'k',
        retryAt: DateTime.utc(2030),
        lastError: 'boom',
      );
      await s.save([original]);
      final back = (await s.load()).single;
      expect(back.priority, 3);
      expect(back.dependsOn, ['0']);
      expect(back.mergeKey, 'k');
      expect(back.retryAt, DateTime.utc(2030));
      expect(back.lastError, 'boom');
    });

    test('files written by 0.1.x still load', () async {
      final file = File('${dir.path}/q.json')
        ..writeAsStringSync(
          '[{"id":"1","entityKey":"e","type":"t","payload":{},'
          '"attempts":2,"createdAt":"2026-01-01T00:00:00.000Z"}]',
        );
      final back = (await JsonFileMutationStore(file).load()).single;
      expect(back.priority, 0);
      expect(back.dependsOn, isEmpty);
      expect(back.retryAt, isNull);
    });
  });

  group('batched queue saves', () {
    test('burst of enqueues causes fewer saves than mutations', () async {
      final counting = _CountingStore();
      final queue = OfflineQueue(store: counting, handler: (_) async {});
      await Future.wait([
        for (var i = 0; i < 30; i++) queue.enqueue(type: 't', entityKey: '$i'),
      ]);
      expect(counting.saves, lessThan(30));
      expect(await counting.load(), hasLength(30));
    });
  });
}

class _CountingStore implements MutationStore {
  final _inner = InMemoryMutationStore();
  int saves = 0;

  @override
  Future<List<Mutation>> load() => _inner.load();

  @override
  Future<void> save(List<Mutation> mutations) async {
    saves++;
    await Future<void>.delayed(Duration.zero);
    await _inner.save(mutations);
  }
}
