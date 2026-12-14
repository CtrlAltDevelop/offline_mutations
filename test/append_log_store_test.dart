import 'dart:convert';
import 'dart:io';

import 'package:offline_mutations/io.dart';
import 'package:offline_mutations/offline_mutations.dart';
import 'package:test/test.dart';

Mutation m(String id, {int v = 0}) =>
    Mutation(id: id, entityKey: 'e', type: 't', payload: {'v': v});

void main() {
  late Directory dir;
  late File file;

  setUp(() {
    dir = Directory.systemTemp.createTempSync('append_log_');
    file = File('${dir.path}/q.log');
  });
  tearDown(() => dir.deleteSync(recursive: true));

  List<String> lines() =>
      file.readAsLinesSync().where((l) => l.trim().isNotEmpty).toList();

  test('round-trips and appends only the changes', () async {
    final store = AppendLogMutationStore(file);
    await store.load();
    final (a, b, b1, c) = (m('a'), m('b'), m('b', v: 1), m('c'));
    await store.save([a, b]);
    await store.save([a, b1, c]);
    await store.save([b1, c]);
    expect(lines(), hasLength(2 + 2 + 1));
    expect(lines().last, contains('"del":"a"'));

    final loaded = await AppendLogMutationStore(file).load();
    expect(loaded.map((x) => x.id), ['b', 'c']);
    expect(loaded.first.payload['v'], 1);
  });

  test('compacts when the log outgrows the live data', () async {
    final store = AppendLogMutationStore(file, compactAfter: 2);
    await store.load();
    for (var i = 0; i < 10; i++) {
      await store.save([m('a', v: i)]);
    }
    expect(lines().length, lessThan(6));
    expect((await AppendLogMutationStore(file).load()).single.payload['v'], 9);
  });

  test('compact() rewrites to one line per live mutation', () async {
    final store = AppendLogMutationStore(file, compactAfter: 1000);
    await store.load();
    await store.save([m('a'), m('b')]);
    await store.save([m('b')]);
    await store.compact();
    expect(lines(), hasLength(1));
  });

  test('a torn last line is ignored and cleaned up', () async {
    file.writeAsStringSync(
      '${jsonEncode({'put': m('a').toJson()})}\n{"put":{"id":"b"',
    );
    final store = AppendLogMutationStore(file);
    expect((await store.load()).map((x) => x.id), ['a']);
    await store.save([m('a'), m('c')]);
    expect((await AppendLogMutationStore(file).load()).map((x) => x.id), [
      'a',
      'c',
    ]);
  });

  test('corruption before the last line is an error', () async {
    file.writeAsStringSync('garbage\n${jsonEncode({'del': 'x'})}\n');
    expect(AppendLogMutationStore(file).load(), throwsFormatException);
  });

  test('reads a JsonFileMutationStore file and upgrades it', () async {
    await JsonFileMutationStore(file).save([m('a'), m('b')]);
    final store = AppendLogMutationStore(file);
    expect((await store.load()).map((x) => x.id), ['a', 'b']);
    await store.save([m('a'), m('b'), m('c')]);
    expect((await AppendLogMutationStore(file).load()).map((x) => x.id), [
      'a',
      'b',
      'c',
    ]);
  });

  test('a failed append forces a full rewrite on the next save', () async {
    final store = AppendLogMutationStore(file);
    await store.load();
    final (a, b) = (m('a'), m('b'));
    await store.save([a]);
    file.deleteSync();
    Directory(file.path).createSync(); // appending to a directory throws
    await expectLater(store.save([a, b]), throwsA(isA<FileSystemException>()));
    Directory(file.path).deleteSync();
    await store.save([a, b]);
    expect((await AppendLogMutationStore(file).load()).map((x) => x.id), [
      'a',
      'b',
    ]);
  });

  test('a reordered list is still stored correctly', () async {
    final store = AppendLogMutationStore(file);
    await store.load();
    await store.save([m('a'), m('b')]);
    await store.save([m('b'), m('a')]);
    expect((await AppendLogMutationStore(file).load()).map((x) => x.id), [
      'b',
      'a',
    ]);
  });

  test('works as an OfflineQueue store', () async {
    final queue = OfflineQueue(
      store: AppendLogMutationStore(file),
      handler: (_) async {},
    );
    await queue.enqueue(type: 't', entityKey: 'e', id: 'x');
    expect((await AppendLogMutationStore(file).load()).single.id, 'x');
    await queue.flush();
    expect(await AppendLogMutationStore(file).load(), isEmpty);
  });
}
