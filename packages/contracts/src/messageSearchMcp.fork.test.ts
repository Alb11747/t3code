import { describe, expect, it } from "vite-plus/test";
import * as DateTime from "effect/DateTime";
import * as Schema from "effect/Schema";

import { MessageSearchParameters } from "./messageSearchMcp.fork.ts";

const decode = Schema.decodeUnknownSync(MessageSearchParameters);

describe("message search time bounds", () => {
  it.each([
    "2026-02-30T00:00:00Z",
    "2025-02-29T00:00:00-05:00",
    "2026-04-31T00:00:00+02:00",
    "2026-12-01T24:00:00Z",
    "2026-12-01T00:00:00.0001Z",
    "2026-12-01T00:00:00",
    "2026-12-01",
    "2026-12-01T00:00:00+24:00",
    "9999-12-31T23:59:59-01:00",
    "",
  ])("rejects %s at either bound", (bound) => {
    expect(() => decode({ since: bound })).toThrow();
    expect(() => decode({ until: bound })).toThrow();
  });

  it("normalizes offsets and preserves milliseconds across a date boundary", () => {
    const { since, until } = decode({
      since: "2024-02-29T00:15:30.1+05:30",
      until: "2024-02-29T22:59:59.123-02:00",
    });
    expect(since && DateTime.formatIso(since)).toBe("2024-02-28T18:45:30.100Z");
    expect(until && DateTime.formatIso(until)).toBe("2024-03-01T00:59:59.123Z");
    expect(decode({ until: "2026-12-01T00:00:00Z" }).until).toBeDefined();
  });
});
