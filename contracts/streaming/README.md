# contracts/streaming — cross-language Server-Sent Events fixtures

Exact bytes for Server-Sent Events frames, so that every SDK that streams
SSE frames an event the same way and refuses the same unsafe input.

## `sse-framing.json`

```json
{
  "version": 1,
  "heartbeat": ": ping\n\n",
  "cases": [
    {
      "name": "id-named-retry",
      "event": { "id": "42", "event": "tick", "retry_ms": 3000, "data": "x" },
      "bytes": "id: 42\nevent: tick\nretry: 3000\ndata: x\n\n"
    },
    { "name": "lf-in-event-refused", "event": { "event": "evil\ndata: x", "data": "y" }, "error": true }
  ]
}
```

For each case, frame `event` with the SDK's SSE encoder and compare the
result byte for byte with `bytes`. A case with `"error": true` must be
refused, and nothing may be written to the stream. `event` fields that are
absent are unset: no `id:`, `event:` or `retry:` line. `retry_ms` is in
milliseconds. `heartbeat` is the comment frame an idle stream writes.

## Rules the cases pin

- **Field order.** `id:`, then `event:`, then `retry:`, each only when set,
  then the data lines, then a blank line. Every field is written as
  `name: value`, with one space after the colon.
- **One `data:` field per line of data.** CRLF, a lone CR and a lone LF each
  end a line, as the SSE parser treats them, so data cannot end its event
  early or inject `event:`, `id:` or `retry:` fields. Empty data, and the
  empty line after a trailing line break, are still written as `data: `.
- **Refused input.** CR or LF in the event name or ID, NUL in the ID (the
  parser ignores such an ID), and a negative retry.
- **Heartbeat.** An idle stream writes the comment `: ping` followed by a
  blank line. Clients ignore comments. A stream should send one at least
  every 30 seconds while it is otherwise idle (Go's default is 15 seconds).

## Consumers

| SDK | Status |
|---|---|
| Go | `go/neutronrealtime` (`TestSSEFramingGolden`). |
