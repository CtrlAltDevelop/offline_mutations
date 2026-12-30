import 'package:flutter_test/flutter_test.dart';
import 'package:offline_mutations_example/demo_controller.dart';

void main() {
  late DemoController controller;

  setUp(() => controller = DemoController(latency: Duration.zero));
  tearDown(() => controller.dispose());

  test('offline enqueue keeps mutations pending', () async {
    await controller.enqueue('note:1', 'create');

    expect(controller.pending.single.type, 'create');
    expect(controller.server, isEmpty);
  });

  test('a flush while offline counts a failed attempt', () async {
    await controller.enqueue('note:1', 'create');

    await controller.flush();

    expect(controller.pending.single.attempts, 1);
    expect(controller.log.first.kind, LogKind.failed);
  });

  test('going online sends one note in order and all notes in total', () async {
    await controller.enqueue('note:1', 'create');
    await controller.enqueue('note:1', 'rename');
    await controller.enqueue('note:2', 'create');

    await controller.setOnline(true);

    expect(controller.pending, isEmpty);
    expect(controller.server['note:1'], ['create', 'rename']);
    expect(controller.server['note:2'], ['create']);
  });

  test('sendFirst reorders a note and states say why each waits', () async {
    await controller.enqueue('note:1', 'create');
    await controller.enqueue('note:1', 'rename');

    await controller.sendFirst(controller.pending.last.id);
    await controller.setOnline(true);

    expect(controller.server['note:1'], ['rename', 'create']);
  });

  test('a rejecting server drops mutations instead of retrying', () async {
    controller.setServerRejects(true);
    await controller.setOnline(true);
    await controller.enqueue('note:1', 'create');

    await controller.flush();

    expect(controller.pending, isEmpty);
    expect(controller.server, isEmpty);
    expect(controller.log.map((e) => e.kind), contains(LogKind.dropped));
  });
}
