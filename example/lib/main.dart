import 'package:material_ui/material_ui.dart';

import 'demo_controller.dart';
import 'pages/log_page.dart';
import 'pages/notes_page.dart';
import 'pages/queue_page.dart';

void main() => runApp(const DemoApp());

/// Root of the demo. Pass a [controller] to drive it from tests.
class DemoApp extends StatefulWidget {
  /// Creates the app; owns its controller unless one is supplied.
  const DemoApp({super.key, this.controller});

  /// Optional controller, mainly for tests. The caller disposes it.
  final DemoController? controller;

  @override
  State<DemoApp> createState() => _DemoAppState();
}

class _DemoAppState extends State<DemoApp> {
  late final DemoController _controller;
  int _tab = 0;

  @override
  void initState() {
    super.initState();
    _controller = widget.controller ?? DemoController();
  }

  @override
  void dispose() {
    if (widget.controller == null) _controller.dispose();
    super.dispose();
  }

  @override
  Widget build(BuildContext context) {
    final pages = [
      NotesPage(controller: _controller),
      QueuePage(controller: _controller),
      LogPage(controller: _controller),
    ];
    return MaterialApp(
      title: 'offline_mutations',
      theme: ThemeData(colorScheme: .fromSeed(seedColor: Colors.indigo)),
      home: Scaffold(
        appBar: AppBar(title: const Text('offline_mutations')),
        body: IndexedStack(index: _tab, children: pages),
        bottomNavigationBar: ListenableBuilder(
          listenable: _controller,
          builder: (context, _) => NavigationBar(
            selectedIndex: _tab,
            onDestinationSelected: (index) => setState(() => _tab = index),
            destinations: [
              const NavigationDestination(
                icon: Icon(Icons.edit_note),
                label: 'Notes',
              ),
              NavigationDestination(
                icon: Badge.count(
                  count: _controller.pending.length,
                  isLabelVisible: _controller.pending.isNotEmpty,
                  child: const Icon(Icons.outbox),
                ),
                label: 'Queue',
              ),
              const NavigationDestination(
                icon: Icon(Icons.list_alt),
                label: 'Log',
              ),
            ],
          ),
        ),
      ),
    );
  }
}
