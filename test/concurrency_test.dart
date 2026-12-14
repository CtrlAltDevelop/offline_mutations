import 'dart:async';

import 'package:offline_mutations/offline_mutations.dart';
import 'package:test/test.dart';

void main() {
  test('maxConcurrency limits parallel sends across entities', () async {
    var active = 0;
    var peak = 0;
    final queue = OfflineQueue(
      store: InMemoryMutationStore(),
      maxConcurrency: 2,
      handler: (m) async {
        peak = active + 1 > peak ? active + 1 : peak;
        active++;
        await Future<void>.delayed(const Duration(milliseconds: 5));
        active--;
      },
    );
    for (var i = 0; i < 6; i++) {
      await queue.enqueue(type: 't', entityKey: 'e$i');
    }
    await queue.flush();
    expect(peak, 2);
    expect(await queue.pending, isEmpty);
  });

  test('default is unlimited', () async {
    var active = 0;
    var peak = 0;
    final queue = OfflineQueue(
      store: InMemoryMutationStore(),
      handler: (m) async {
        active++;
        peak = active > peak ? active : peak;
        await Future<void>.delayed(const Duration(milliseconds: 5));
        active--;
      },
    );
    for (var i = 0; i < 4; i++) {
      await queue.enqueue(type: 't', entityKey: 'e$i');
    }
    await queue.flush();
    expect(peak, 4);
  });
}
