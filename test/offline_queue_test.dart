import 'dart:async';
import 'dart:io';

import 'package:offline_mutations/io.dart';
import 'package:offline_mutations/offline_mutations.dart';
import 'package:test/test.dart';

void main() {
  late InMemoryMutationStore store;
  late List<Mutation> seen;
  late List<Mutation> dropped;

  OfflineQueue build({
    required MutationHandler handler,
    int maxAttempts = 3,
    MutationStore? customStore,
  }) =>
      OfflineQueue(
        store: customStore ?? store,
        handler: handler,
        maxAttempts: maxAttempts,
        onDropped: (m, _) => dropped.add(m),
      );

  setUp(() {
    store = InMemoryMutationStore();
    seen = [];
    dropped = [];
  });

  test('enqueue persists the mutation to the store', () async {
    final queue = build(handler: (m) async {});

    final m = await queue.enqueue(
      type: 'rename',
      entityKey: 'note:1',
      payload: {'title': 'a'},
    );

    expect((await store.load()).single.id, m.id);
    expect((await queue.pending).single.payload, {'title': 'a'});
  });

  test('enqueue with an existing id is ignored (idempotent)', () async {
    final queue = build(handler: (m) async {});

    await queue.enqueue(type: 't', entityKey: 'e', id: 'same');
    await queue.enqueue(type: 't', entityKey: 'e', id: 'same');

    expect(await queue.pending, hasLength(1));
  });

  test('flush runs mutations of one entity strictly in order', () async {
    final queue = build(
      handler: (m) async {
        await Future<void>.delayed(
          Duration(milliseconds: m.type == 'a' ? 20 : 0),
        );
        seen.add(m);
      },
    );
    await queue.enqueue(type: 'a', entityKey: 'e');
    await queue.enqueue(type: 'b', entityKey: 'e');
    await queue.enqueue(type: 'c', entityKey: 'e');

    await queue.flush();

    expect(seen.map((m) => m.type), ['a', 'b', 'c']);
    expect(await queue.pending, isEmpty);
  });

  test('different entities flush concurrently', () async {
    final gate = Completer<void>();
    final queue = build(
      handler: (m) async {
        if (m.entityKey == 'slow') await gate.future;
        seen.add(m);
      },
    );
    await queue.enqueue(type: 't', entityKey: 'slow');
    await queue.enqueue(type: 't', entityKey: 'fast');

    final flushing = queue.flush();
    await Future<void>.delayed(Duration.zero);

    expect(seen.map((m) => m.entityKey), ['fast']);
    gate.complete();
    await flushing;
    expect(seen, hasLength(2));
  });

  test(
    'transient failure keeps the mutation and blocks only its entity',
    () async {
      final queue = build(
        handler: (m) async {
          if (m.type == 'boom') throw Exception('offline');
          seen.add(m);
        },
      );
      await queue.enqueue(type: 'boom', entityKey: 'a');
      await queue.enqueue(type: 'after', entityKey: 'a');
      await queue.enqueue(type: 'other', entityKey: 'b');

      await queue.flush();

      expect(seen.map((m) => m.type), ['other']);
      final pending = await queue.pending;
      expect(pending.map((m) => m.type), ['boom', 'after']);
      expect(pending.first.attempts, 1);
    },
  );

  test(
    'mutation is dropped after maxAttempts and the chain continues',
    () async {
      final queue = build(
        maxAttempts: 2,
        handler: (m) async {
          if (m.type == 'boom') throw Exception('nope');
          seen.add(m);
        },
      );
      await queue.enqueue(type: 'boom', entityKey: 'a');
      await queue.enqueue(type: 'after', entityKey: 'a');

      await queue.flush(); // attempt 1, chain blocked
      expect(seen, isEmpty);
      await queue.flush(); // attempt 2 -> dropped, 'after' proceeds

      expect(dropped.single.type, 'boom');
      expect(seen.single.type, 'after');
      expect(await queue.pending, isEmpty);
    },
  );

  test('PermanentFailure drops immediately', () async {
    final queue = build(
      handler: (m) async {
        throw const PermanentFailure('400 bad request');
      },
    );
    await queue.enqueue(type: 't', entityKey: 'e');

    await queue.flush();

    expect(dropped, hasLength(1));
    expect(await queue.pending, isEmpty);
  });

  test('a new queue restores pending mutations from the store', () async {
    final first = build(handler: (m) async => throw Exception('offline'));
    await first.enqueue(type: 't', entityKey: 'e', payload: {'n': 1});
    await first.flush();

    final second = build(handler: (m) async => seen.add(m));
    await second.flush();

    expect(seen.single.payload, {'n': 1});
    expect(seen.single.attempts, 1);
  });

  test('concurrent flush calls share one run', () async {
    var calls = 0;
    final queue = build(
      handler: (m) async {
        calls++;
        await Future<void>.delayed(const Duration(milliseconds: 10));
      },
    );
    await queue.enqueue(type: 't', entityKey: 'e');

    await Future.wait([queue.flush(), queue.flush()]);

    expect(calls, 1);
  });

  test('mutations enqueued during a flush are sent by it', () async {
    final handled = <String>[];
    late OfflineQueue queue;
    queue = build(
      handler: (m) async {
        handled.add(m.type);
        if (m.type == 'first') {
          await queue.enqueue(type: 'late', entityKey: 'z');
        }
      },
    );
    await queue.enqueue(type: 'first', entityKey: 'e');

    await queue.flush();

    expect(handled, ['first', 'late']);
    expect(await queue.pending, isEmpty);
  });

  group('JsonFileMutationStore', () {
    late Directory dir;
    setUp(() => dir = Directory.systemTemp.createTempSync('om_test'));
    tearDown(() => dir.deleteSync(recursive: true));

    test('round-trips mutations through a file', () async {
      final file = File('${dir.path}/q.json');
      final fileStore = JsonFileMutationStore(file);
      final queue = build(
        handler: (m) async => throw Exception('offline'),
        customStore: fileStore,
      );
      await queue.enqueue(type: 't', entityKey: 'e', payload: {'k': 'v'});
      await queue.flush();

      final loaded = await JsonFileMutationStore(file).load();

      expect(loaded.single.payload, {'k': 'v'});
      expect(loaded.single.attempts, 1);
    });

    test('load returns empty list when the file is missing', () async {
      final loaded = await JsonFileMutationStore(
        File('${dir.path}/none.json'),
      ).load();
      expect(loaded, isEmpty);
    });
  });
}
