import { EnvironmentId, RunId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type { OrchestrationV2SearchThreadResult } from "@t3tools/contracts/orchestrationV2";
import { scopedThreadKey } from "@t3tools/client-runtime/environment";
import { RegistryContext } from "@effect/atom-react";
import * as AsyncResult from "effect/reactivity/AsyncResult";
import * as AtomRegistry from "effect/reactivity/AtomRegistry";
import { expect, it } from "vite-plus/test";
import { userEvent } from "vite-plus/test/browser";
import { environmentThreadDetails } from "~/state/threads";
import { act, render } from "../../../test/render";
import { ThreadFindBar } from "./ThreadFindBar";
import { closeThreadFind, openThreadFindOnQuery, useThreadFindStore } from "./threadFindStore";
import { useThreadFind } from "./useThreadFind";

type Result = OrchestrationV2SearchThreadResult;
let registry = AtomRegistry.make();
/** The newest search request. Each has an atom of its own, as each has its own stream. */
const request = () =>
  [...registry.getNodes().values()].findLast((node) =>
    node.atom.label?.[0].startsWith("environment-data:orchestration:thread-find-progressive"),
  );
let answered: ReturnType<typeof request>;

/** A frame as the server sends it: matches per message, with `selected` pinned. */
function frame(counts: Record<string, number>, selected: string | null, complete: boolean): Result {
  let startIndex = 0;
  const navigation = Object.entries(counts).map(([entryId, count]) => {
    const entry = { entryId, runId: RunId.make("run"), count, startIndex };
    startIndex += count;
    return entry;
  });
  const entry = navigation.find((candidate) => candidate.entryId === selected);
  return {
    ...(complete ? {} : { complete: false }),
    snapshotSequence: 1,
    totalMatches: startIndex,
    activeIndex: entry?.startIndex ?? 0,
    navigation,
    match: entry ? { entryId: entry.entryId, runId: entry.runId, occurrence: 0 } : null,
  };
}

const thread = { environmentId: EnvironmentId.make("env"), threadId: ThreadId.make("thread") };
const open = (query: string) => {
  closeThreadFind();
  registry = AtomRegistry.make();
  answered = undefined;
  openThreadFindOnQuery(scopedThreadKey(thread), { query });
};
async function receive(data: Result) {
  await expect.poll(request).toBeDefined();
  answered = request();
  await act(() =>
    answered?.setInitialValue(AsyncResult.success(data, { waiting: data.complete === false })),
  );
}

/** The visible counter, without its screen-reader copy. */
const shownLabel = (bar: Element) => bar.querySelector("span[aria-hidden]")?.textContent;

function Find(props: { matches: string[] }) {
  const { barProps, timelineProps } = useThreadFind({ thread, enabled: true, progressive: true });
  const match = timelineProps.activeFindMatch;
  const shown = match
    ? `${timelineProps.findNavigationId}:${match.entryId}#${match.occurrence}`
    : "";
  if (props.matches.at(-1) !== shown) props.matches.push(shown);
  return <ThreadFindBar {...barProps} stepRef={null} />;
}

it("steps through a running count and keeps the match when newer counts arrive", async () => {
  const matches: string[] = [];
  open("needle");
  await using screen = await render(
    <RegistryContext value={registry}>
      <Find matches={matches} />
    </RegistryContext>,
  );
  const label = () => shownLabel(screen.getByRole("search").element());
  const next = screen.getByRole("button", { name: "Next match" });
  await expect.poll(label).toBe("Searching…");
  expect(next.element()).toBeDisabled();

  await receive(frame({ b: 2, c: 5 }, "b", false));
  await expect.poll(label).toBe("1/7+");
  await userEvent.click(next);
  await userEvent.click(next);
  await expect.poll(label).toBe("3/7+");
  const selected = matches.at(-1);
  expect(selected).toMatch(/:c#0$/);

  const seen = matches.length;
  await receive(frame({ a: 4, b: 2, c: 5 }, "b", false));
  await expect.poll(label).toBe("7/11+");
  await receive(frame({ a: 4, b: 2, c: 5, d: 1 }, "b", true));
  await expect.poll(label).toBe("7/12");
  expect(matches.slice(seen)).toEqual([]);
  closeThreadFind();
});

it("keeps stepping during a long count, also when the thread changes", async () => {
  const matches: string[] = [];
  open("needle");
  await using screen = await render(
    <RegistryContext value={registry}>
      <Find matches={matches} />
    </RegistryContext>,
  );
  const label = () => shownLabel(screen.getByRole("search").element());
  const next = screen.getByRole("button", { name: "Next match" });
  const listed = Object.fromEntries(Array.from({ length: 17 }, (_, i) => [`m${i}`, 1]));
  await receive({ ...frame(listed, "m8", false), totalMatches: 40 });
  await expect.poll(label).toBe("9/40+");
  // Going to an old match loads history, which changes the thread's content.
  const content = [...registry.getNodes().values()].find(
    (node) => node.atom === environmentThreadDetails.threadAtom(thread),
  );
  await act(() => content?.setInitialValue({ projection: {} } as never));
  for (const step of [10, 11, 12, 13]) {
    await userEvent.click(next);
    await expect.poll(label).toBe(`${step}/40+`);
  }
  expect(request()).toBe(answered);
  // The fifth step nears the end of the list, so a new one is asked for around it.
  await userEvent.click(next);
  await expect.poll(label).toBe("14/40+");
  await expect.poll(() => request() !== undefined && request() !== answered).toBe(true);
  expect(useThreadFindStore.getState()).toMatchObject({
    start: { entryId: "m13", occurrence: 0 },
    offset: 0,
  });
  const selected = matches.at(-1);
  // Its first frames know less than the list on screen, which stays and ends at m16.
  await receive(frame({ m13: 1 }, "m13", false));
  for (const step of [15, 16, 17]) {
    await userEvent.click(next);
    await expect.poll(label).toBe(`${step}/40+`);
  }
  await userEvent.click(next);
  await userEvent.click(next);
  expect(useThreadFindStore.getState().offset).toBe(0);
  const last = matches.at(-1);
  expect(last).not.toBe(selected);
  const relisted = Object.fromEntries(Array.from({ length: 17 }, (_, i) => [`m${i + 5}`, 1]));
  await receive({ ...frame(relisted, "m13", false), totalMatches: 60 });
  await expect.poll(label).toBe("12/60+");
  expect(matches.at(-1)).toBe(last);
  closeThreadFind();
});

it("asks for the number of a selected match the full count does not list", async () => {
  const matches: string[] = [];
  open("needle");
  await using screen = await render(
    <RegistryContext value={registry}>
      <Find matches={matches} />
    </RegistryContext>,
  );
  await receive(frame({ b: 2, z: 5 }, "b", false));
  await userEvent.click(screen.getByRole("button", { name: "Previous match" }));
  await expect.poll(() => shownLabel(screen.getByRole("search").element())).toBe("7/7+");
  const selected = matches.at(-1);
  expect(selected).toMatch(/:z#4$/);
  await receive({ ...frame({ b: 2, c: 9 }, "b", true), totalMatches: 88 });
  await expect
    .poll(() => useThreadFindStore.getState().start)
    .toEqual({ entryId: "z", occurrence: 4 });
  await expect.poll(() => request() !== undefined && request() !== answered).toBe(true);
  expect(matches.at(-1)).toBe(selected);
  const match = { entryId: "z", runId: RunId.make("run"), occurrence: 4 };
  await receive({ ...frame({ z: 5 }, "z", true), totalMatches: 88, activeIndex: 85, match });
  await expect.poll(() => shownLabel(screen.getByRole("search").element())).toBe("86/88");
  expect(matches.at(-1)).toBe(selected);
  closeThreadFind();
});

it("says there are no results only once the search is complete", async () => {
  open("absent");
  await using screen = await render(
    <RegistryContext value={registry}>
      <Find matches={[]} />
    </RegistryContext>,
  );
  const label = () => shownLabel(screen.getByRole("search").element());
  await expect.poll(label).toBe("Searching…");
  await receive(frame({}, null, true));
  await expect.poll(label).toBe("0/0");
  closeThreadFind();
});
