import type { EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type { ThreadUsage } from "@t3tools/contracts/threadUsage.fork";
import { T, useGT } from "gt-react";
import { serverEnvironment } from "../../state/server";
import { useAtomCommand } from "../../state/use-atom-command";
import { useState } from "react";
import { useStableCallback } from "../../hooks/useStableCallback";
import { Button } from "../ui/button";
import {
  Dialog,
  DialogFooter,
  DialogHeader,
  DialogPanel,
  DialogPopup,
  DialogTitle,
} from "../ui/dialog";

type Counts = ThreadUsage["total"];
const number = new Intl.NumberFormat(undefined, { maximumSignificantDigits: 4 });
const tokens = (n: number) => n.toLocaleString();
function UsageRow({ label, counts: c }: { label: string; counts: Counts }) {
  return (
    <tr className="border-b align-top">
      <th className="max-w-48 py-2 pr-3 text-left font-medium wrap-anywhere">
        {label}
        {(c.partial + c.missing + c.otherInput + c.otherOutput > 0 || c.unknownOther) && (
          <div className="text-xs text-muted-foreground">
            <T>Partial</T>
          </div>
        )}
      </th>
      <td>{c.measured && (!c.unknownInput || c.input) ? tokens(c.input) : "–"}</td>
      <td>{c.measured && (!c.unknownOutput || c.output) ? tokens(c.output) : "–"}</td>
      <td>
        {c.priced ? "$" + number.format(c.usd) : "–"}
        {c.priced > 0 && c.priced < c.input + c.output && (
          <div className="text-muted-foreground">
            <T>Partial</T>
          </div>
        )}
      </td>
      <td>
        {c.calibrated ? number.format(c.points) : "–"}
        {c.calibrated > 0 && c.calibrated < c.input + c.output && (
          <div className="text-muted-foreground">
            <T>Partial</T>
          </div>
        )}
      </td>
    </tr>
  );
}

function Report({ data }: { data: ThreadUsage }) {
  const gt = useGT();
  const c = data.total;
  const sum = c.input + c.output;
  if (!c.measured && !c.missing && !data.remote && !data.deletedWithoutReceipts && !data.truncated)
    return <T>No usage yet.</T>;
  return (
    <div className="space-y-3 text-sm tabular-nums">
      <p>
        <T>Lifetime on this machine</T> · {c.measured} <T>measured turns</T> ({c.partial}{" "}
        <T>partial</T>) · {c.missing} <T>unmeasured</T>
      </p>
      {data.deletedWithoutReceipts > 0 && (
        <p>
          {data.deletedWithoutReceipts}{" "}
          <T>deleted subagents have no retained usage receipts. Totals are partial.</T>
        </p>
      )}
      {data.truncated && (
        <p>
          <T>Read limit reached. Totals are partial.</T>
        </p>
      )}
      {data.remote > 0 && (
        <p>
          {data.remote}{" "}
          <T>tasks on another machine excluded. History before a move may also be missing.</T>
        </p>
      )}
      <div className="overflow-x-auto">
        <table className="w-full text-right text-xs [&_td]:py-2 [&_td]:pl-3">
          <thead>
            <tr className="border-b text-muted-foreground">
              <th className="text-left">
                <T>Work</T>
              </th>
              <th>
                <T>Input</T>
              </th>
              <th>
                <T>Output</T>
              </th>
              <th>
                <T>API USD</T>
              </th>
              <th>
                <T>Pro pp</T>
              </th>
            </tr>
          </thead>
          <tbody>
            <UsageRow label={gt`This thread`} counts={data.self} />
            <UsageRow
              label={gt`Subagents` + " (" + data.childCount + ")"}
              counts={data.descendants}
            />
            <UsageRow label={gt`Total`} counts={c} />
            {data.models.map((row) => (
              <UsageRow key={row.id} {...row} />
            ))}
          </tbody>
        </table>
      </div>
      <p>
        <T>Reported subsets of input</T> · {c.unknownCache || !c.measured ? "–" : tokens(c.cached)}{" "}
        <T>cache reads</T> · {tokens(c.written)} <T>known cache writes</T>.{" "}
        <T>Output includes reasoning</T> ({tokens(c.reasoning)} <T>reported</T>).
      </p>
      {(c.otherInput + c.otherOutput > 0 || c.unknownOther) && (
        <p>
          <T>Claude native subagents and compaction, outside totals and unpriced</T> ·{" "}
          {c.unknownOther && !c.otherInput ? "–" : tokens(c.otherInput)} <T>input</T> ·{" "}
          {c.unknownOther && !c.otherOutput ? "–" : tokens(c.otherOutput)} <T>output</T>{" "}
          {c.unknownOther && <T>(incomplete)</T>}
        </p>
      )}
      {data.children.length > 0 && (
        <details>
          <summary className="cursor-pointer">
            <T>Largest subagents by tokens, own work only</T>
          </summary>
          {data.children.map(({ id, label, counts }) => (
            <div key={id} className="flex justify-between gap-3 py-1">
              <span className="truncate">{label}</span>
              <span>{counts.measured ? tokens(counts.input + counts.output) : "–"}</span>
            </div>
          ))}
        </details>
      )}
      <div className="space-y-2 text-xs text-muted-foreground">
        <p>
          <T>
            API-equivalent estimate at standard base rates. Speed, long requests and cache duration
            can change prices. Actual spend is not recorded.
          </T>{" "}
          {tokens(sum - c.priced)} <T>known tokens unpriced.</T>
        </p>
        <p>
          <T>
            Pro pp estimates equivalent percentage points of one Codex Pro week. Only calibrated
            Astra 6.3 and Sol 6.2 rates qualify. Claude plan usage is unavailable.
          </T>{" "}
          {tokens(c.calibrated)} / {tokens(sum)}{" "}
          <T>
            known tokens covered. Actual plan usage cannot be attributed to this thread. Dashes mean
            unavailable.
          </T>
        </p>
        <p>
          <T>
            Up to 20 models and 20 subagents shown. Other machines and earlier history there are
            excluded.
          </T>
        </p>
      </div>
    </div>
  );
}

type Snapshot = { key: string; data: ThreadUsage | "loading" | "error" | "empty" };

export function useThreadUsage(
  environmentId: EnvironmentId,
  threadId: ThreadId | null,
  key: string,
  allowed: boolean,
) {
  const [snapshot, setSnapshot] = useState<Snapshot | null>(null);
  if (snapshot && snapshot.key !== key) setSnapshot(null);
  const read = useAtomCommand(serverEnvironment.threadUsage, { reportFailure: false });
  const open = useStableCallback(() => {
    if (!threadId || !allowed) {
      setSnapshot({ key, data: "empty" });
      return;
    }
    const pending: Snapshot = { key, data: "loading" };
    setSnapshot(pending);
    void read({ environmentId, input: { threadId } }).then((result) => {
      setSnapshot((current) =>
        current === pending
          ? { key, data: result._tag === "Success" ? result.value : "error" }
          : current,
      );
    });
  });
  return {
    open,
    close: () => setSnapshot(null),
    data: snapshot?.key === key ? snapshot.data : null,
  };
}

export function ThreadUsageDialog(props: {
  data: Snapshot["data"];
  refresh: () => void;
  allowed: boolean;
  onClose: () => void;
  onLimits: (() => boolean) | undefined;
}) {
  return (
    <Dialog
      open
      onOpenChange={(open) => {
        if (!open) props.onClose();
      }}
    >
      <DialogPopup className="max-w-2xl">
        <DialogHeader>
          <DialogTitle>
            <T>Thread usage</T>
          </DialogTitle>
          {props.onLimits && (
            <Button
              variant="ghost"
              size="sm"
              onClick={() => {
                if (props.onLimits?.()) props.onClose();
              }}
            >
              <T>Account limits</T>
            </Button>
          )}
        </DialogHeader>
        <DialogPanel>
          {!props.allowed ? (
            <T>Thread read access required.</T>
          ) : props.data === "empty" ? (
            <T>No usage yet.</T>
          ) : props.data === "loading" ? (
            <T>Loading…</T>
          ) : props.data === "error" ? (
            <T>Could not read thread usage.</T>
          ) : (
            <Report data={props.data} />
          )}
        </DialogPanel>
        {props.allowed && props.data !== "empty" && (
          <DialogFooter variant="bare">
            <Button
              size="sm"
              variant="outline"
              disabled={props.data === "loading"}
              onClick={props.refresh}
            >
              <T>Refresh</T>
            </Button>
          </DialogFooter>
        )}
      </DialogPopup>
    </Dialog>
  );
}
