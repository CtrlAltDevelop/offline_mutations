import 'package:material_ui/material_ui.dart';

import '../demo_controller.dart';

/// Controls for the fake network plus one card per note.
class NotesPage extends StatelessWidget {
  /// Creates the page.
  const NotesPage({super.key, required this.controller});

  /// The demo state this page reads and drives.
  final DemoController controller;

  @override
  Widget build(BuildContext context) {
    return ListenableBuilder(
      listenable: controller,
      builder: (context, _) => ListView(
        padding: const EdgeInsets.all(16),
        children: [
          _NetworkCard(controller: controller),
          const SizedBox(height: 8),
          for (final key in noteKeys)
            _NoteCard(entityKey: key, controller: controller),
        ],
      ),
    );
  }
}

class _NetworkCard extends StatelessWidget {
  const _NetworkCard({required this.controller});

  final DemoController controller;

  @override
  Widget build(BuildContext context) {
    return Card(
      child: Column(
        children: [
          SwitchListTile(
            title: const Text('Online'),
            subtitle: const Text('Going online flushes the queue'),
            value: controller.online,
            onChanged: controller.setOnline,
          ),
          SwitchListTile(
            title: const Text('Server rejects (422)'),
            subtitle: const Text('Mutations are dropped, not retried'),
            value: controller.serverRejects,
            onChanged: controller.setServerRejects,
          ),
          Padding(
            padding: const EdgeInsets.fromLTRB(16, 0, 16, 12),
            child: Align(
              alignment: Alignment.centerLeft,
              child: FilledButton.icon(
                onPressed: controller.flushing ? null : controller.flush,
                icon: const Icon(Icons.sync),
                label: Text(controller.flushing ? 'Flushing…' : 'Flush now'),
              ),
            ),
          ),
        ],
      ),
    );
  }
}

class _NoteCard extends StatelessWidget {
  const _NoteCard({required this.entityKey, required this.controller});

  final String entityKey;
  final DemoController controller;

  static const _actions = ['create', 'rename', 'delete'];

  @override
  Widget build(BuildContext context) {
    final applied = controller.server[entityKey] ?? const [];
    final waiting = controller.pending
        .where((m) => m.entityKey == entityKey)
        .length;
    final theme = Theme.of(context);

    return Card(
      child: Padding(
        padding: const EdgeInsets.all(16),
        child: Column(
          crossAxisAlignment: CrossAxisAlignment.start,
          children: [
            Row(
              children: [
                Text(entityKey, style: theme.textTheme.titleMedium),
                const Spacer(),
                if (waiting > 0) Chip(label: Text('$waiting waiting')),
              ],
            ),
            const SizedBox(height: 8),
            Text('Server applied', style: theme.textTheme.labelMedium),
            const SizedBox(height: 4),
            if (applied.isEmpty)
              const Text('nothing yet')
            else
              Wrap(
                spacing: 6,
                children: [for (final t in applied) Chip(label: Text(t))],
              ),
            const SizedBox(height: 8),
            Wrap(
              spacing: 8,
              children: [
                for (final action in _actions)
                  FilledButton.tonal(
                    onPressed: () => controller.enqueue(entityKey, action),
                    child: Text(action),
                  ),
              ],
            ),
          ],
        ),
      ),
    );
  }
}
