# Contributing

Thanks for helping out. Bug reports, ideas and pull requests are all welcome.

## Setup

```bash
dart pub get
```

## Before opening a pull request

```bash
dart format --set-exit-if-changed .
dart analyze --fatal-infos
dart test
```

If you touch `example/`, also run:

```bash
cd example
flutter analyze
flutter test
```

## Guidelines

- Add a test for every change in behavior. Write it first and watch it fail.
- Document every public member; the `public_member_api_docs` lint is on.
- Keep the package dependency-free.
- Use conventional commit messages: `feat:`, `fix:`, `refactor:`, `docs:`,
  `test:`, `chore:`.
- Add a line to `CHANGELOG.md` for user-visible changes.

## Reporting bugs

Include the Dart or Flutter version, a minimal reproduction, and what you
expected to happen. If the bug involves ordering or retries, the sequence of
`enqueue` and `flush` calls plus what your handler throws is usually enough.
