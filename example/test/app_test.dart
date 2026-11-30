import 'package:flutter_test/flutter_test.dart';
import 'package:material_ui/material_ui.dart';
import 'package:offline_mutations_example/demo_controller.dart';
import 'package:offline_mutations_example/main.dart';

void main() {
  testWidgets('queued mutations show up on the Queue page', (tester) async {
    final controller = DemoController(latency: Duration.zero);
    addTearDown(controller.dispose);
    await tester.pumpWidget(DemoApp(controller: controller));

    await tester.tap(find.text('create').first);
    await tester.pump();
    await tester.tap(find.text('Queue'));
    await tester.pump();

    expect(find.text('note:1'), findsOneWidget);
    expect(find.text('create'), findsOneWidget);
  });

  testWidgets('going online sends the mutation and empties the queue', (
    tester,
  ) async {
    final controller = DemoController(latency: Duration.zero);
    addTearDown(controller.dispose);
    await tester.pumpWidget(DemoApp(controller: controller));
    await tester.tap(find.text('create').first);
    await tester.pump();

    await tester.tap(find.byType(Switch).first);
    await tester.pump(const Duration(milliseconds: 200));
    await tester.tap(find.text('Queue'));
    await tester.pump();

    expect(find.text('Nothing pending'), findsOneWidget);
  });
}
