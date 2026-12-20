import { IsoDateTime } from "@t3tools/contracts";
import * as Schema from "effect/Schema";

// CLIProxyQuotaRouter CodexPreview (a8823ec) attests both plan windows under
// the same lock as the account decision. Missing observations can also mean
// incomplete polling, even when the primary duration is a week.
const decodeWindows = Schema.decodeUnknownOption(
  Schema.Struct({ "5h": IsoDateTime, "7d": IsoDateTime }),
);
export function freshDelegateWindows(raw: unknown, after: number, now: number) {
  const windows = decodeWindows(raw);
  if (windows._tag === "None") return false;
  return [windows.value["5h"], windows.value["7d"]].every((value) => {
    const observed = Date.parse(value);
    return observed > after && observed <= now && now - observed <= 2 * 60_000;
  });
}
