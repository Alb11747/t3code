// The shadow path exposes preparation separately from preflight. Its text never
// enters a provider call or a durable claim.
export { prepareShadowContinuation } from "./SwitchContinuation.fork.ts";

// Pure preflight only. There is deliberately no provider I/O here. Real sessions must
// first prove root correlation and header propagation, including in-place reuse.
import {
  accountRoom,
  strictHeaders,
  type AccountRoom,
  type StrictMove,
} from "./SwitchAdmission.fork.ts";
// oxlint-disable-next-line effecttsgo/node-builtin-import -- stable synchronous identifier, as in StepArchive.
import * as NodeCrypto from "node:crypto";

// The caller supplies the original accepted input ID, never the retry's run ID.
// Hash the tuple to avoid exposing T3 identifiers or exceeding the wire limit.
export function logicalTurn(move: Omit<StrictMove, "turn">, originalInput: string): StrictMove {
  const turn = NodeCrypto.createHash("sha256")
    .update(move.move)
    .update("\0")
    .update(move.epoch)
    .update("\0")
    .update(originalInput)
    .digest("hex");
  return { ...move, turn };
}

interface Snapshot {
  binding: StrictMove;
  provider: "codex" | "claude";
  owner: string;
  originalInput: string;
  phase: "switch" | "new-turn" | "in-turn";
  disposition: "unsent" | "uncertain" | "sent";
  admission: unknown;
  account: AccountRoom | null;
  now: number;
  funding: "plan-only" | "inherited" | "override" | "unknown";
  stopped: boolean;
  blocked: boolean;
  enabled: boolean;
  revision: string;
}
export function preflight(expected: Snapshot, current: Snapshot) {
  if (expected.disposition !== "unsent" || current.disposition !== "unsent")
    return { decision: "reconcile" } as const;
  const binding = current.binding;
  if (
    !expected.enabled ||
    expected.blocked ||
    expected.stopped ||
    !current.enabled ||
    current.stopped ||
    current.blocked ||
    !current.originalInput ||
    !current.revision ||
    current.revision !== expected.revision ||
    current.provider !== expected.provider ||
    current.owner !== expected.owner ||
    current.originalInput !== expected.originalInput ||
    current.phase !== expected.phase ||
    binding.move !== expected.binding.move ||
    binding.epoch !== expected.binding.epoch ||
    binding.turn !== expected.binding.turn ||
    binding.generation !== expected.binding.generation ||
    binding.turn !== logicalTurn(binding, current.originalInput).turn
  )
    return { decision: "invalidate" } as const;
  const account = current.account;
  if (
    current.funding !== "plan-only" ||
    !account ||
    account.provider !== current.provider ||
    !current.owner ||
    account.owner !== current.owner ||
    !(
      account.observedAt > 0 &&
      account.observedAt <= current.now &&
      current.now < account.validUntil
    ) ||
    (current.provider === "claude" && account.extraUsage !== "off")
  )
    return { decision: "hold" } as const;
  if (
    current.phase !== "in-turn" &&
    accountRoom(account, current.owner, current.phase, current.now) !== "available"
  )
    return { decision: "hold" } as const;
  const headers = strictHeaders(
    binding,
    current.admission,
    current.now,
    current.phase === "in-turn",
  );
  return headers ? ({ decision: "shadow", headers } as const) : ({ decision: "hold" } as const);
}
