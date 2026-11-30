import 'dart:async';
import 'dart:io';

import 'package:offline_mutations/io.dart';
import 'package:offline_mutations/offline_mutations.dart';
import 'package:test/test.dart';

/// Store that can be told to fail, to exercise disk errors.
class FlakyStore implements MutationStore {
  final _inner = InMemoryMutationStore();
  bool failSaves = false;
  int loadFailures = 0;

  @override
  Future<List<Mutation>> load() async {
    if (loadFailures > 0) {
      loadFailures--;
      throw const FileSystemException('cannot read');
    }
    return _inner.load();
  }

  @override
  Future<void> save(List<Mutation> mutations) async {
    if (failSaves) throw const FileSystemException('disk full');
    await _inner.save(mutations);
  }
}

void main() {
  late FlakyStore store;
  late List<Mutation> seen;

  setUp(() {
    store = FlakyStore();
    seen = [];
  });

  test(
    'flush during a running flush also sends mutations enqueued since',
    () async {
      final gate = Completer<void>();
      final queue = OfflineQueue(
        store: store,
        handler: (m) async {
          if (m.entityKey == 'x') await gate.future;
          seen.add(m);
        },
      );
      await queue.enqueue(type: 'a', entityKey: 'x');
      final first = queue.flush();
      await Future<void>.delayed(Duration.zero);
      await queue.enqueue(type: 'b', entityKey: 'y');
      final second = queue.flush();

      gate.complete();
      await Future.wait([first, second]);

      expect(seen.map((m) => m.type), unorderedEquals(['a', 'b']));
      expect(await queue.pending, isEmpty);
    },
  );

  test(
    'overlapping flushes do not burn attempts of a failing entity',
    () async {
      final queue = OfflineQueue(
        store: store,
        handler: (m) async => throw Exception('offline'),
      );
      await queue.enqueue(type: 'a', entityKey: 'e');

      await Future.wait([queue.flush(), queue.flush()]);

      expect((await queue.pending).single.attempts, 1);
    },
  );

  test(
    'a save failure after a successful send is not a handler failure',
    () async {
      final queue = OfflineQueue(
        store: store,
        handler: (m) async => seen.add(m),
      );
      await queue.enqueue(type: 'a', entityKey: 'e');
      await queue.enqueue(type: 'b', entityKey: 'e');

      store.failSaves = true;
      await expectLater(queue.flush(), throwsA(isA<FileSystemException>()));
      store.failSaves = false;

      final pending = await queue.pending;
      expect(pending.map((m) => m.type), ['a', 'b']);
      expect(pending.first.attempts, 0);

      await queue.flush(); // at-least-once: 'a' is resent, hence the key
      expect(seen.map((m) => m.type), ['a', 'a', 'b']);
      expect(await queue.pending, isEmpty);
    },
  );

  test('a throwing onDropped does not stop the chain', () async {
    final errors = <Object>[];
    final queue = OfflineQueue(
      store: store,
      handler: (m) async {
        if (m.type == 'bad') throw const PermanentFailure('422');
        seen.add(m);
      },
      onDropped: (m, error) => throw Exception('callback bug'),
    );
    await queue.enqueue(type: 'bad', entityKey: 'e');
    await queue.enqueue(type: 'ok', entityKey: 'e');

    await runZonedGuarded(queue.flush, (error, _) => errors.add(error));

    expect(seen.single.type, 'ok');
    expect(errors, hasLength(1));
    expect(await queue.pending, isEmpty);
  });

  test('onDropped still fires when persisting the drop fails', () async {
    final dropped = <Mutation>[];
    final queue = OfflineQueue(
      store: store,
      handler: (m) async => throw const PermanentFailure('422'),
      onDropped: (m, _) => dropped.add(m),
    );
    await queue.enqueue(type: 'a', entityKey: 'e');

    store.failSaves = true;
    await expectLater(queue.flush(), throwsA(isA<FileSystemException>()));

    expect(dropped.single.type, 'a');
  });

  test('a failed enqueue save does not leave the mutation queued', () async {
    final queue = OfflineQueue(store: store, handler: (m) async {});

    store.failSaves = true;
    await expectLater(
      queue.enqueue(type: 'a', entityKey: 'e', id: 'a'),
      throwsA(isA<FileSystemException>()),
    );
    store.failSaves = false;

    expect(await queue.pending, isEmpty);
    final retry = await queue.enqueue(type: 'a', entityKey: 'e', id: 'a');
    expect(retry.id, 'a');
    expect((await store.load()).single.id, 'a');
  });

  test('a failed load can be retried on the same queue', () async {
    store.loadFailures = 1;
    final queue = OfflineQueue(store: store, handler: (m) async {});

    await expectLater(queue.pending, throwsA(isA<FileSystemException>()));

    expect(await queue.pending, isEmpty);
  });

  test('JsonFileMutationStore creates missing parent directories', () async {
    final dir = Directory.systemTemp.createTempSync('om_test');
    addTearDown(() => dir.deleteSync(recursive: true));
    final fileStore = JsonFileMutationStore(File('${dir.path}/a/b/q.json'));

    await fileStore.save([Mutation(id: '1', entityKey: 'e', type: 't')]);

    expect((await fileStore.load()).single.id, '1');
  });
}
