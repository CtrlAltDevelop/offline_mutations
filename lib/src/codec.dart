import 'dart:convert';

import 'mutation.dart';

/// Reads a JSON list of mutations; blank text is an empty list. Throws
/// [FormatException] naming [source] otherwise. Not part of the public API.
List<Mutation> decodeMutations(String text, String source) {
  if (text.trim().isEmpty) return const [];
  final decoded = jsonDecode(text);
  if (decoded is! List<Object?>) {
    throw FormatException('Expected a JSON list in $source');
  }
  return [
    for (final item in decoded)
      if (item case final Map<String, Object?> map)
        Mutation.fromJson(map)
      else
        throw FormatException('Malformed entry in $source: $item'),
  ];
}
