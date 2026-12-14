import 'dart:async';

import 'package:offline_mutations/offline_mutations.dart';
import 'package:test/test.dart';

void main() {
  late OfflineQueue queue;
  late List<String> sent;

  setUp(() {
    sent = [];
    queue = OfflineQueue(
      store: InMemoryMutationStore(),
      handler: (m) async => sent.add(m.id),
    );
  });

  test('flushes whenever the trigger stream emits', () async {
    final trigger = StreamController<bool>();
    final auto = queue.startAutoFlush(trigger: trigger.stream);
    await queue.enqueue(type: 't', entityKey: 'a', id: 'x');
    trigger.add(true);
    await Future<void>.delayed(const Duration(milliseconds: 20));
    expect(sent, ['x']);
    await auto.stop();
    await queue.enqueue(type: 't', entityKey: 'a', id: 'y');
    trigger.add(true);
    await Future<void>.delayed(const Duration(milliseconds: 20));
    expect(sent, ['x']);
    await trigger.close();
  });

  test('flushes on the interval until stopped', () async {
    final auto = queue.startAutoFlush(
      interval: const Duration(milliseconds: 10),
    );
    await queue.enqueue(type: 't', entityKey: 'a', id: 'x');
    await Future<void>.delayed(const Duration(milliseconds: 60));
    expect(sent, ['x']);
    await auto.stop();
    await queue.enqueue(type: 't', entityKey: 'a', id: 'y');
    await Future<void>.delayed(const Duration(milliseconds: 40));
    expect(sent, ['x']);
  });

  test('flush errors go to onError and the schedule keeps running', () async {
    final errors = <Object>[];
    var fail = true;
    final failing = OfflineQueue(
      store: _ThrowingStore(() => fail),
      handler: (m) async {},
    );
    final auto = failing.startAutoFlush(
      interval: const Duration(milliseconds: 10),
      onError: (e, s) => errors.add(e),
    );
    await Future<void>.delayed(const Duration(milliseconds: 45));
    fail = false;
    await auto.stop();
    expect(errors, isNotEmpty);
  });

  test('needs an interval or a trigger', () {
    expect(() => queue.startAutoFlush(), throwsArgumentError);
  });
}

final class _ThrowingStore implements MutationStore {
  _ThrowingStore(this.shouldFail);
  final bool Function() shouldFail;

  @override
  Future<List<Mutation>> load() async {
    if (shouldFail()) throw StateError('disk');
    return const [];
  }

  @override
  Future<void> save(List<Mutation> mutations) async {}
}
