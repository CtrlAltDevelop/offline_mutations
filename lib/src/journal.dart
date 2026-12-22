import 'mutation.dart';
import 'mutation_store.dart';

/// One change to a stored list; returns a new list.
typedef Change = List<Mutation> Function(List<Mutation> items);

/// An in-memory list mirrored to a [MutationStore]. Not part of the public API.
///
/// Changes apply to [items] at once. Changes made while a save waits to start
/// share one write. When a save fails, its changes are removed and the later
/// ones replayed on what was last saved, so a rejected change is never written
/// by a later save.
final class Journal {
  /// Mirrors to [store] and calls [_onChange] after each change of [items].
  Journal(this.store, this._onChange);

  /// Where the list is persisted.
  final MutationStore store;
  final void Function() _onChange;

  /// The current list, including changes not saved yet.
  List<Mutation> items = const [];
  List<Mutation> _persisted = const [];
  final _unsaved = <Change>[];
  Future<void> _saves = Future.value();
  Future<void>? _scheduled;

  /// Completes when every save requested so far has finished.
  Future<void> get settled => _saves;

  /// Reads the list from [store].
  Future<void> load() async => items = _persisted = await store.load();

  /// Applies [change] now and completes once it is saved.
  Future<void> commit(Change change) async {
    _unsaved.add(change);
    items = change(items);
    _onChange();
    final save = _scheduled ??= _saves.then((_) => _save());
    _saves = save.then((_) {}, onError: (Object _) {});
    await save;
  }

  Future<void> _save() async {
    _scheduled = null;
    final count = _unsaved.length;
    final snapshot = items;
    try {
      await store.save(snapshot);
      _persisted = snapshot;
      _unsaved.removeRange(0, count);
    } on Object {
      _unsaved.removeRange(0, count);
      items = _unsaved.fold(_persisted, (list, change) => change(list));
      _onChange();
      rethrow;
    }
  }
}
