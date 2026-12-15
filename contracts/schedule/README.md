# contracts/schedule — cross-language recurring-schedule fixtures

Golden occurrences for cron schedules, so that every SDK that offers
recurring jobs computes the same instants, across daylight saving changes
included.

## `golden.json`

```json
{
  "version": 1,
  "cases": [
    {
      "name": "new-york-named-spring-forward",
      "spec": "30 2 * * *",
      "zone": "America/New_York",
      "from": "2026-03-07T12:00:00Z",
      "rule": "skipped 02:30 fires at 03:00 EDT",
      "next": ["2026-03-08T07:00:00Z", "..."]
    }
  ]
}
```

For each case, evaluate `spec` in the IANA `zone` and list the first
`len(next)` occurrences strictly after `from`, each computed from the one
before it. Compare as instants; `next` is written in UTC. `rule` says in
words what the case pins.

Specs are five-field cron (minute, hour, day of month, month, day of week,
with names such as `SUN`), the descriptors `@yearly`, `@annually`,
`@monthly`, `@weekly`, `@daily`, `@hourly`, and `@every <duration>`.

## Rules the cases pin

- **Named hours follow the wall clock.** When the hour field names specific
  hours, a wall time that a fall-back repeats fires once, at its first
  instant, and a wall time that a spring-forward skips fires once, at the
  first instant after the jump. Several skipped times coalesce into that one
  run.
- **Wildcard hours follow elapsed time.** When the hour field allows every
  hour, the repeated hour fires again and the skipped hour produces nothing.
- **Day of month OR day of week.** When both are restricted, a day matching
  either fires; when either allows every value, both must match. A field
  allows every value when it lists all of them (`*`, or a range or list that
  covers the field).
- **`@every d`** is elapsed time aligned to the Unix epoch (every multiple of
  `d` since 1970-01-01T00:00:00Z) and ignores the zone, so independent
  processes compute the same instants.

Zones covered: Europe/London and America/New_York (both 2026 transitions),
Australia/Lord_Howe (a 30-minute shift), America/Santiago (transitions at
midnight), and America/Los_Angeles weekly and monthly schedules across both
changes.

## Consumers

| SDK | Status |
|---|---|
| Go | `go/neutronjobs/scheduler` (`TestCronGolden`). Expected values are recorded with `go test ./neutronjobs/scheduler -run TestCronGolden -update-golden`, and every DST case is also pinned by a hand-written test there. |
| TypeScript | Not yet a consumer. `neutron-data/src/queue/cron.ts` has no per-schedule zone and no `@every`. It also maps a skipped wall time forward by the length of the gap (02:30 in a one-hour gap fires at 03:30) rather than at the jump, so `0,30 2 * * *` fires twice on a spring-forward day; the `*-spring-forward` named-hour cases record the rule above. |
| Rust, Python | Not consumers; their cron is UTC-only or zone-less. |
