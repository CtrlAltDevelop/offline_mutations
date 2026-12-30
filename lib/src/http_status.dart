import 'mutation.dart';

/// Turns an HTTP status into what a `MutationHandler` should throw. Returns
/// for a 1xx or 2xx status. A number below 100 (some clients report 0 when
/// there was no response) throws an ordinary [Exception].
///
/// * 409 and 412 throw [ConflictException] with [body].
/// * 401, 408, 423, 425, 429, 3xx and 5xx can be retried: [RetryLater] when
///   [retryAfter] (a `Retry-After` header: seconds or an HTTP date) is
///   readable (at most a year is taken), otherwise an ordinary [Exception].
/// * Every other 4xx throws [PermanentFailure].
///
/// [now] is what an HTTP date is compared with (default: the current time).
void throwForStatus(
  int status, {
  String? retryAfter,
  Object? body,
  DateTime? now,
}) {
  if (status >= 100 && status < 300) return;
  if (status == 409 || status == 412) throw ConflictException(body);
  final message = body == null ? 'HTTP $status' : 'HTTP $status: $body';
  const retryable = {401, 408, 423, 425, 429};
  if (status >= 400 && status < 500 && !retryable.contains(status)) {
    throw PermanentFailure(message);
  }
  final delay = _parseRetryAfter(retryAfter, now);
  // An absurd value would overflow the `retryAt` computed from it.
  if (delay != null) {
    throw RetryLater(delay > _longestDelay ? _longestDelay : delay);
  }
  throw Exception(message);
}

const _longestDelay = Duration(days: 365);

const _months = [
  'Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', //
  'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec',
];

final _httpDate = RegExp(
  r'^\w{3}, (\d{2}) (\w{3}) (\d{4}) (\d{2}):(\d{2}):(\d{2}) GMT$',
);

/// `dart:io` has a date parser, but it is not available on the web.
Duration? _parseRetryAfter(String? value, DateTime? now) {
  if (value == null) return null;
  final text = value.trim();
  final seconds = int.tryParse(text);
  if (seconds != null) {
    if (seconds < 0) return null;
    // Clamped before the Duration, whose microseconds would wrap around.
    final most = _longestDelay.inSeconds;
    return Duration(seconds: seconds > most ? most : seconds);
  }
  final match = _httpDate.firstMatch(text);
  if (match == null) return null;
  final month = _months.indexOf(match[2]!) + 1;
  if (month == 0) return null;
  int part(int group) => int.parse(match[group]!);
  final date = DateTime.utc(part(3), month, part(1), part(4), part(5), part(6));
  final delay = date.difference(now ?? DateTime.now().toUtc());
  return delay.isNegative ? Duration.zero : delay;
}
