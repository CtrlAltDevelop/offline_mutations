import 'dart:async';

import 'package:offline_mutations/offline_mutations.dart';
import 'package:test/test.dart';

void main() {
  late DateTime now;
  late List<String> sent;
  Object? error;

  setUp(() {
    now = DateTime.utc(2026);
    sent = [];
    error = null;
  });

  OfflineQueue build({BackoffPolicy? backoff, DateTime Function()? clock}) =>
      OfflineQueue(
        store: InMemoryMutationStore(),
        backoff: backoff,
        clock: clock ?? () => now,
        handler: (m) async {
          final failure = error;
          if (failure != null) throw failure;
          sent.add(m.id);
        },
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

  test('stateOf says what holds a mutation back', () async {
    final queue = build(backoff: const BackoffPolicy());
    await add(queue, 'a', entity: 'e');
    await add(queue, 'b', entity: 'e');
    await add(queue, 'c', dependsOn: ['a']);

    expect(await queue.stateOf('a'), MutationState.ready);
    expect(await queue.stateOf('b'), MutationState.waitingForEarlier);
    expect(await queue.stateOf('c'), MutationState.waitingForDependency);
    expect(await queue.stateOf('x'), isNull);

    queue.pause();
    expect(await queue.stateOf('a'), MutationState.paused);
    queue.resume();

    error = Exception('offline');
    await queue.flush();
    expect(await queue.stateOf('a'), MutationState.backingOff);
  });

  test('update changes a pending mutation and resets its retries', () async {
    final queue = build(backoff: const BackoffPolicy());
    await add(queue, 'a');
    error = Exception('offline');
    await queue.flush();

    final next = await queue.update('a', payload: {'v': 2}, priority: 3);

    expect(next!.payload, {'v': 2});
    expect(next.priority, 3);
    expect(next.attempts, 0);
    expect(next.retryAt, isNull);
    expect((await queue.pending).single, same(next));
    expect(await queue.update('x', priority: 1), isNull);
  });

  test('update refuses a mutation that is being sent', () async {
    final gate = Completer<void>();
    final queue = OfflineQueue(
      store: InMemoryMutationStore(),
      handler: (m) => gate.future,
    );
    await add(queue, 'a');
    final flush = queue.flush();
    await Future<void>.delayed(Duration.zero);

    expect(await queue.update('a', priority: 1), isNull);
    expect(await queue.stateOf('a'), MutationState.sending);
    gate.complete();
    await flush;
  });

  test('retryNow ends the backoff of the chosen mutations', () async {
    final queue = build(backoff: const BackoffPolicy());
    await add(queue, 'a');
    await add(queue, 'b');
    error = Exception('offline');
    await queue.flush();
    error = null;

    expect(await queue.retryNow(id: 'a'), 1);
    await queue.flush();
    expect(sent, ['a']);
    expect(await queue.retryNow(), 1);
    await queue.flush();
    expect(sent, ['a', 'b']);
    expect(() => queue.retryNow(id: 'a', entityKey: 'a'), throwsArgumentError);
  });

  test('retryNow does not count a wait that is already over', () async {
    final queue = build(backoff: const BackoffPolicy());
    await add(queue, 'a');
    error = Exception('offline');
    await queue.flush();
    now = now.add(const Duration(hours: 1));

    expect(await queue.retryNow(), 0);
  });

  test('copyWith replaces the dependencies', () {
    final old = Mutation(id: 'a', entityKey: 'e', type: 't', dependsOn: ['x']);

    expect(old.copyWith(dependsOn: ['y']).dependsOn, ['y']);
    expect(old.copyWith().dependsOn, ['x']);
  });

  test('restore keeps mutations as they were and skips pending ids', () async {
    final queue = build();
    await add(queue, 'a');
    final old = Mutation(
      id: 'b',
      entityKey: 'b',
      type: 't',
      attempts: 2,
      createdAt: DateTime.utc(2020),
    );

    expect(await queue.restore([old, old, (await queue.pending).single]), 1);
    expect((await queue.pending).last, same(old));
  });

  test('discardDeadLetters removes only the matching ones', () async {
    final queue = build();
    await add(queue, 'a');
    await add(queue, 'b');
    error = const PermanentFailure('no');
    await queue.flush();

    expect(await queue.discardDeadLetters((m) => m.id == 'a'), 1);
    expect((await queue.deadLetters).map((m) => m.id), ['b']);
  });

  group('waitFor', () {
    test('reports sent, dropped and cancelled', () async {
      final queue = build();
      await add(queue, 'a');
      final sending = queue.waitFor('a');
      await queue.flush();
      expect(await sending, MutationOutcome.sent);

      await add(queue, 'b');
      final dropping = queue.waitFor('b');
      error = const PermanentFailure('no');
      await queue.flush();
      expect(await dropping, MutationOutcome.dropped);

      await add(queue, 'c');
      final cancelling = queue.waitFor('c');
      final cancel = queue.cancel(id: 'c');
      expect(await cancelling, MutationOutcome.cancelled);
      await cancel;
    });

    test('answers at once for what already left', () async {
      final queue = build();
      await add(queue, 'a');
      error = const PermanentFailure('no');
      await queue.flush();

      expect(await queue.waitFor('a'), MutationOutcome.dropped);
      expect(await queue.waitFor('x'), MutationOutcome.notPending);
    });

    test('fails when the queue is disposed', () async {
      final queue = build();
      await add(queue, 'a');
      final waiting = expectLater(queue.waitFor('a'), throwsStateError);
      await queue.dispose();
      await waiting;
    });
  });

  test('watchPending emits the current list and each change', () async {
    final queue = build();
    await add(queue, 'a', entity: 'e');
    final seen = <List<String>>[];
    final watch = queue
        .watchPending(entityKey: 'e')
        .listen((items) => seen.add([for (final m in items) m.id]));
    await pumpEventQueue();
    await add(queue, 'other');
    await pumpEventQueue();
    await add(queue, 'b', entity: 'e');
    await pumpEventQueue();
    await queue.flush();
    await pumpEventQueue();

    expect(seen.first, ['a']);
    expect(seen[1], ['a', 'b']);
    expect(seen.last, isEmpty);
    await watch.cancel();
  });

  group('startAutoRetry', () {
    test('flushes when a retry becomes due', () async {
      final queue = build(
        backoff: const BackoffPolicy(base: Duration(milliseconds: 20)),
        clock: () => DateTime.now().toUtc(),
      );
      await add(queue, 'a');
      final auto = queue.startAutoRetry();
      error = Exception('offline');
      await queue.flush();
      error = null;

      expect(await queue.waitFor('a'), MutationOutcome.sent);
      await auto.stop();
    });

    test('does nothing after stop', () async {
      final queue = build(
        backoff: const BackoffPolicy(base: Duration(milliseconds: 10)),
        clock: () => DateTime.now().toUtc(),
      );
      await add(queue, 'a');
      final auto = queue.startAutoRetry();
      error = Exception('offline');
      await queue.flush();
      error = null;
      await auto.stop();
      await Future<void>.delayed(const Duration(milliseconds: 40));

      expect(sent, isEmpty);
    });
  });

  test('MutationRouter picks a handler by type', () async {
    final calls = <String>[];
    final router = MutationRouter(
      {'a': (m) async => calls.add('a')},
      fallback: (m) async => calls.add('fallback'),
    );
    Mutation of(String type) => Mutation(id: type, entityKey: 'e', type: type);

    await router(of('a'));
    await router(of('b'));

    expect(calls, ['a', 'fallback']);
    expect(MutationRouter({}).call(of('b')), throwsException);
  });

  test('throwForStatus maps statuses to failures', () {
    Matcher retryIn(Duration delay) =>
        throwsA(isA<RetryLater>().having((e) => e.delay, 'delay', delay));
    final ordinary = throwsA(
      allOf(
        isException,
        isNot(isA<PermanentFailure>()),
        isNot(isA<RetryLater>()),
      ),
    );

    throwForStatus(204);
    expect(() => throwForStatus(409), throwsA(isA<ConflictException>()));
    expect(() => throwForStatus(422), throwsA(isA<PermanentFailure>()));
    expect(() => throwForStatus(401), ordinary);
    expect(() => throwForStatus(503, retryAfter: 'soon'), ordinary);
    expect(
      () => throwForStatus(429, retryAfter: '7'),
      retryIn(const Duration(seconds: 7)),
    );
    expect(
      () => throwForStatus(
        503,
        retryAfter: 'Thu, 01 Jan 2026 00:00:30 GMT',
        now: now,
      ),
      retryIn(const Duration(seconds: 30)),
    );
  });

  test('throwForStatus never takes a missing response for success', () {
    expect(() => throwForStatus(0), throwsException);
  });

  test('throwForStatus limits an absurd Retry-After', () {
    for (final value in ['99999999999999', 'Fri, 01 Jan 9999 00:00:00 GMT']) {
      expect(
        () => throwForStatus(429, retryAfter: value, now: now),
        throwsA(
          isA<RetryLater>()
              .having((e) => e.delay, 'delay', const Duration(days: 365)),
        ),
      );
    }
  });

  test('StringMutationStore round-trips through a string', () async {
    String? text;
    StringMutationStore store() => StringMutationStore(
          read: () async => text,
          write: (value) async => text = value,
        );
    expect(await store().load(), isEmpty);

    await store().save([Mutation(id: 'a', entityKey: 'e', type: 't')]);

    expect((await store().load()).single.id, 'a');
    text = '{}';
    expect(store().load(), throwsFormatException);
  });
}
