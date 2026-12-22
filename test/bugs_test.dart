import 'dart:async';
import 'dart:io';

import 'package:offline_mutations/io.dart';
import 'package:offline_mutations/offline_mutations.dart';
import 'package:test/test.dart';

/// Store whose saves can be made to fail, or held until released.
class GatedStore implements MutationStore {
  final _inner = InMemoryMutationStore();
  bool failSaves = false;
  int failNext = 0;
  Completer<void>? gate;

  @override
  Future<List<Mutation>> load() => _inner.load();

  @override
  Future<void> save(List<Mutation> mutations) async {
    final held = gate;
    gate = null;
    if (held != null) await held.future;
    if (failSaves || failNext-- > 0) {
      throw const FileSystemException('disk full');
    }
    await _inner.save(mutations);
  }
}

void main() {
  test('compact() before load() keeps the stored queue', () async {
    final dir = Directory.systemTemp.createTempSync('om_test');
    addTearDown(() => dir.deleteSync(recursive: true));
    final file = File('${dir.path}/q.log');
    await AppendLogMutationStore(
      file,
    ).save([Mutation(id: '1', entityKey: 'e', type: 't')]);

    await AppendLogMutationStore(file).compact();

    final left = await AppendLogMutationStore(file).load();
    expect(left.map((m) => m.id), ['1']);
  });

  test('a mutation enqueued during a flush is sent by that flush', () async {
    final sent = <String>[];
    late final OfflineQueue queue;
    queue = OfflineQueue(
      store: InMemoryMutationStore(),
      handler: (m) async {
        sent.add(m.type);
        if (m.type == 'a') await queue.enqueue(type: 'b', entityKey: 'y');
      },
    );
    await queue.enqueue(type: 'a', entityKey: 'x');

    await queue.flush();

    expect(sent, ['a', 'b']);
  });

  test('a failed dead-letter save keeps the mutation queued', () async {
    final dead = GatedStore()..failSaves = true;
    final queue = OfflineQueue(
      store: InMemoryMutationStore(),
      deadLetterStore: dead,
      handler: (m) async => throw const PermanentFailure('422'),
    );
    await queue.enqueue(type: 'a', entityKey: 'e', id: 'a');

    await expectLater(queue.flush(), throwsA(isA<FileSystemException>()));

    expect((await queue.pending).map((m) => m.id), ['a']);
  });

  test('discarding a dead letter does not release its dependents', () async {
    final sent = <String>[];
    final queue = OfflineQueue(
      store: InMemoryMutationStore(),
      handler: (m) async {
        if (m.id == 'p') throw const PermanentFailure('422');
        sent.add(m.id);
      },
    );
    await queue.enqueue(type: 't', entityKey: 'a', id: 'p');
    await queue.flush();
    await queue.enqueue(type: 't', entityKey: 'b', id: 'c', dependsOn: ['p']);

    await queue.discardDeadLetter('p');
    await queue.flush();

    expect(sent, isEmpty);
    expect((await queue.deadLetters).map((m) => m.id), ['c']);
  });

  test('a rejected enqueue is not persisted by a later save', () async {
    final store = GatedStore();
    final queue = OfflineQueue(store: store, handler: (m) async {});
    await queue.pending;
    final gate = store.gate = Completer<void>();
    final first = queue.enqueue(type: 't', entityKey: 'e', id: 'a');
    await Future<void>.delayed(Duration.zero); // the save of 'a' is running
    final second = queue.enqueue(type: 't', entityKey: 'e', id: 'b');

    store.failNext = 1;
    final rejected = expectLater(first, throwsA(isA<FileSystemException>()));
    gate.complete();
    await rejected;
    await second;

    expect((await queue.pending).map((m) => m.id), ['b']);
    expect((await store.load()).map((m) => m.id), ['b']);
  });
}
