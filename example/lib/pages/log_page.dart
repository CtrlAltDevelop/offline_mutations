import 'package:material_ui/material_ui.dart';

import '../demo_controller.dart';

/// Newest-first activity log.
class LogPage extends StatelessWidget {
  /// Creates the page.
  const LogPage({super.key, required this.controller});

  /// The demo state this page reads.
  final DemoController controller;

  @override
  Widget build(BuildContext context) {
    return ListenableBuilder(
      listenable: controller,
      builder: (context, _) {
        final entries = controller.log;
        if (entries.isEmpty) {
          return const Center(child: Text('No activity yet'));
        }
        return ListView.builder(
          itemCount: entries.length,
          itemBuilder: (context, index) {
            final entry = entries[index];
            return ListTile(
              dense: true,
              leading: Icon(_icon(entry.kind), color: _color(context, entry)),
              title: Text(entry.message),
              trailing: Text(_clock(entry.time)),
            );
          },
        );
      },
    );
  }

  static IconData _icon(LogKind kind) => switch (kind) {
    LogKind.queued => Icons.schedule,
    LogKind.sent => Icons.check_circle,
    LogKind.failed => Icons.cloud_off,
    LogKind.dropped => Icons.delete_forever,
    LogKind.info => Icons.info_outline,
  };

  static Color _color(BuildContext context, LogEntry entry) {
    final scheme = Theme.of(context).colorScheme;
    return switch (entry.kind) {
      LogKind.sent => Colors.green,
      LogKind.failed => scheme.error,
      LogKind.dropped => scheme.error,
      LogKind.queued => scheme.primary,
      LogKind.info => scheme.outline,
    };
  }

  static String _clock(DateTime t) {
    String two(int n) => n.toString().padLeft(2, '0');
    return '${two(t.hour)}:${two(t.minute)}:${two(t.second)}';
  }
}
