import 'package:offline_mutations/offline_mutations.dart';
import 'package:test/test.dart';

void main() {
  test('expired mutations are dead-lettered instead of sent', () async {
    var now = DateTime.utc(2026);
    final sent = <String>[];
    final dropped = <String>[];
    final queue = OfflineQueue(
      store: InMemoryMutationStore(),
      ttl: const Duration(hours: 1),
      clock: () => now,
      onDropped: (m, e) => dropped.add(m.id),
      handler: (m) async => sent.add(m.id),
    );
    await queue.enqueue(type: 't', entityKey: 'a', id: 'old');
    await queue.enqueue(type: 't', entityKey: 'b', id: 'old2');
    now = now.add(const Duration(hours: 2));
    await queue.enqueue(type: 't', entityKey: 'a', id: 'fresh');
    await queue.flush();
    expect(sent, ['fresh']);
    expect(dropped, containsAll(['old', 'old2']));
    final dead = await queue.deadLetters;
    expect(dead.map((m) => m.lastError), everyElement(contains('expired')));
    expect(await queue.pending, isEmpty);
  });

  test('without ttl nothing expires', () async {
    var now = DateTime.utc(2026);
    final sent = <String>[];
    final queue = OfflineQueue(
      store: InMemoryMutationStore(),
      clock: () => now,
      handler: (m) async => sent.add(m.id),
    );
    await queue.enqueue(type: 't', entityKey: 'a', id: 'x');
    now = now.add(const Duration(days: 365));
    await queue.flush();
    expect(sent, ['x']);
  });
}
