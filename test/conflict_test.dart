import 'package:offline_mutations/offline_mutations.dart';
import 'package:test/test.dart';

void main() {
  test('resolver returns a replacement that is sent next', () async {
    final payloads = <Object?>[];
    final queue = OfflineQueue(
      store: InMemoryMutationStore(),
      conflictResolver: (m, c) async =>
          m.copyWith(payload: {'v': c.serverState}),
      handler: (m) async {
        payloads.add(m.payload['v']);
        if (payloads.length == 1) throw const ConflictException(7);
      },
    );
    await queue.enqueue(type: 't', entityKey: 'a', payload: {'v': 1});
    await queue.flush();
    expect(payloads, [1, 7]);
    expect(await queue.pending, isEmpty);
  });

  test('resolver returning null dead-letters the mutation', () async {
    final queue = OfflineQueue(
      store: InMemoryMutationStore(),
      conflictResolver: (m, c) => null,
      handler: (m) async => throw const ConflictException('x'),
    );
    await queue.enqueue(type: 't', entityKey: 'a');
    await queue.flush();
    expect(await queue.pending, isEmpty);
    expect((await queue.deadLetters).single.lastError, contains('Conflict'));
  });

  test('endless conflicts end at maxAttempts', () async {
    var calls = 0;
    final queue = OfflineQueue(
      store: InMemoryMutationStore(),
      maxAttempts: 3,
      conflictResolver: (m, c) => m,
      handler: (m) async {
        calls++;
        throw const ConflictException(null);
      },
    );
    await queue.enqueue(type: 't', entityKey: 'a');
    await queue.flush();
    expect(calls, 3);
    expect(await queue.deadLetters, hasLength(1));
  });

  test('without a resolver a conflict is an ordinary retry', () async {
    final queue = OfflineQueue(
      store: InMemoryMutationStore(),
      handler: (m) async => throw const ConflictException(null),
    );
    await queue.enqueue(type: 't', entityKey: 'a');
    await queue.flush();
    expect((await queue.pending).single.attempts, 1);
  });
}
