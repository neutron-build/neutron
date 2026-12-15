import { describe, expect, it, vi } from "vitest";
import { buildTimestamp } from "./build-timestamp.js";

describe("buildTimestamp", () => {
  it("uses SOURCE_DATE_EPOCH seconds when set", () => {
    expect(buildTimestamp({ SOURCE_DATE_EPOCH: "1700000000" })).toBe("2023-11-14T22:13:20.000Z");
    expect(buildTimestamp({ SOURCE_DATE_EPOCH: "0" })).toBe("1970-01-01T00:00:00.000Z");
  });

  it("ignores the clock when SOURCE_DATE_EPOCH is set", () => {
    vi.useFakeTimers({ toFake: ["Date"] });
    try {
      vi.setSystemTime(new Date("2030-01-01T00:00:00Z"));
      const first = buildTimestamp({ SOURCE_DATE_EPOCH: "1700000000" });
      vi.setSystemTime(new Date("2031-06-15T12:00:00Z"));
      expect(buildTimestamp({ SOURCE_DATE_EPOCH: "1700000000" })).toBe(first);
    } finally {
      vi.useRealTimers();
    }
  });

  it("falls back to the current time when unset or empty", () => {
    vi.useFakeTimers({ toFake: ["Date"] });
    try {
      vi.setSystemTime(new Date("2030-01-01T00:00:00Z"));
      expect(buildTimestamp({})).toBe("2030-01-01T00:00:00.000Z");
      expect(buildTimestamp({ SOURCE_DATE_EPOCH: "" })).toBe("2030-01-01T00:00:00.000Z");
    } finally {
      vi.useRealTimers();
    }
  });

  it("reads process.env by default", () => {
    const saved = process.env.SOURCE_DATE_EPOCH;
    process.env.SOURCE_DATE_EPOCH = "86400";
    try {
      expect(buildTimestamp()).toBe("1970-01-02T00:00:00.000Z");
    } finally {
      if (saved === undefined) delete process.env.SOURCE_DATE_EPOCH;
      else process.env.SOURCE_DATE_EPOCH = saved;
    }
  });

  it("rejects a value that is not a non-negative integer of seconds", () => {
    for (const bad of ["abc", "-1", "1.5", " 1700000000", "1700000000 ", "1e9", "0x10"]) {
      expect(() => buildTimestamp({ SOURCE_DATE_EPOCH: bad }), bad).toThrow(/SOURCE_DATE_EPOCH/);
    }
  });

  it("rejects a value too large for a date", () => {
    expect(() => buildTimestamp({ SOURCE_DATE_EPOCH: "99999999999999999999" })).toThrow(/out of range/);
    expect(() => buildTimestamp({ SOURCE_DATE_EPOCH: "8640000000001" })).toThrow(/out of range/);
  });
});
