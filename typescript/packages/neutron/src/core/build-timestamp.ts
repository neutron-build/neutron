/**
 * The timestamp a build writes into its output (`generatedAt` in adapter
 * metadata, the static policy file and the content manifest).
 *
 * Honours `SOURCE_DATE_EPOCH` (https://reproducible-builds.org/specs/source-date-epoch/):
 * when it is set, the timestamp is that many seconds after the Unix epoch, so
 * two builds of the same sources produce byte-identical output. Unset (or
 * empty), it is the current time, as before.
 *
 * A value that is not a non-negative integer number of seconds is a build
 * error, as the specification asks: silently falling back to the clock would
 * make a build that was meant to be reproducible quietly stop being so.
 */
export function buildTimestamp(env: Record<string, string | undefined> = processEnv()): string {
  const raw = env.SOURCE_DATE_EPOCH;
  if (raw === undefined || raw === "") return new Date().toISOString();
  if (!/^[0-9]+$/.test(raw)) {
    throw new Error(
      `SOURCE_DATE_EPOCH must be a non-negative integer number of seconds since the Unix epoch; got ${JSON.stringify(raw)}`
    );
  }
  const date = new Date(Number(raw) * 1000);
  if (!Number.isSafeInteger(Number(raw)) || Number.isNaN(date.getTime())) {
    throw new Error(`SOURCE_DATE_EPOCH is out of range for a date; got ${JSON.stringify(raw)}`);
  }
  return date.toISOString();
}

function processEnv(): Record<string, string | undefined> {
  return (globalThis as { process?: { env?: Record<string, string | undefined> } }).process?.env ?? {};
}
