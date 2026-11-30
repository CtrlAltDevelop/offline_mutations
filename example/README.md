# offline_mutations example

A Flutter app that shows `offline_mutations` working against a fake server you
can switch offline.

```bash
flutter run
```

## Pages

| Page | What it shows |
| --- | --- |
| Notes | Online and "server rejects" switches, three notes with create / rename / delete, and what the server has applied |
| Queue | Pending mutations grouped by entity, in send order, with failed-attempt counts |
| Log | Queued, sent, failed and dropped events |

## Try this

1. Leave **Online** off.
2. On `note:1` tap **create**, then **rename**. On `note:2` tap **create**.
3. Open **Queue**: two groups, `note:1` with two mutations in order.
4. Turn **Online** on. `note:1` is sent one mutation after the other while
   `note:2` goes through in parallel. Watch **Log**.
5. Turn **Online** off, queue something, tap **Flush now**: the mutation stays
   and shows `failed ×1`.
6. Turn on **Server rejects (422)** and flush: the mutation is dropped.

## Where to look

- `lib/demo_controller.dart`: creates the `OfflineQueue` and a fake handler.
  Copy this as a starting point.
- `lib/pages/`: the three pages, which only read the controller.

The demo uses `InMemoryMutationStore` so it also runs on the web. On mobile and
desktop use `JsonFileMutationStore` from `package:offline_mutations/io.dart`.
