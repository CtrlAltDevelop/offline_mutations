import 'package:flutter/foundation.dart';
import 'package:material_ui/material_ui.dart';
import 'package:offline_mutations/offline_mutations.dart';

import '../demo_controller.dart';

/// Pending mutations grouped by entity, in the order they will be sent.
class QueuePage extends StatelessWidget {
  /// Creates the page.
  const QueuePage({super.key, required this.controller});

  /// The demo state this page reads.
  final DemoController controller;

  @override
  Widget build(BuildContext context) {
    return ListenableBuilder(
      listenable: controller,
      builder: (context, _) {
        final groups = <String, List<Mutation>>{};
        for (final m in controller.pending) {
          (groups[m.entityKey] ??= []).add(m);
        }
        for (final group in groups.values) {
          mergeSort(group, compare: (a, b) => b.priority - a.priority);
        }
        if (groups.isEmpty) {
          return const Center(child: Text('Nothing pending'));
        }
        final theme = Theme.of(context);
        return ListView(
          padding: const EdgeInsets.all(16),
          children: [
            Text(
              'Each group runs in order. Groups run in parallel.',
              style: theme.textTheme.bodyMedium,
            ),
            const SizedBox(height: 8),
            for (final entry in groups.entries)
              Card(
                child: Column(
                  crossAxisAlignment: CrossAxisAlignment.start,
                  children: [
                    Padding(
                      padding: const EdgeInsets.fromLTRB(16, 12, 16, 0),
                      child: Text(
                        entry.key,
                        style: theme.textTheme.titleMedium,
                      ),
                    ),
                    for (final (index, m) in entry.value.indexed)
                      ListTile(
                        leading: CircleAvatar(child: Text('${index + 1}')),
                        title: Text(m.type),
                        subtitle: Text(
                          [
                            ?controller.states[m.id]?.name,
                            if (m.attempts > 0) 'failed ×${m.attempts}',
                            'key ${m.id}',
                          ].join(' · '),
                        ),
                        trailing: index == 0
                            ? null
                            : IconButton(
                                icon: const Icon(Icons.vertical_align_top),
                                tooltip: 'Send first',
                                onPressed: () => controller.sendFirst(m.id),
                              ),
                      ),
                  ],
                ),
              ),
          ],
        );
      },
    );
  }
}
