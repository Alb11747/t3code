import type { Screen } from "../../../test/render";
import { userEvent } from "vite-plus/test/browser";
import { useState, type ComponentProps, type ReactElement } from "react";
import * as DateTime from "effect/DateTime";
import { readTimelinePosition } from "./timelineScrollAnchoring";
import { describe, expect, it, vi } from "vite-plus/test";
import "~/index.css";
import { act } from "../../../test/render";
import { MessagesTimeline } from "./MessagesTimeline";
type TimelineProps = ComponentProps<typeof MessagesTimeline>;
type Entry = TimelineProps["timelineEntries"][number];
type TimelineScreen = Screen & {
  text: () => string;
  button: (name: string | RegExp) => HTMLElement;
};

export function runMessagesTimelineBrowserForkSuite({
  setup,
  environmentQuery,
  v2Item,
  CREATED_AT,
  work,
  renderTimeline,
  message,
  click,
  renderElement,
  baseProps,
}: {
  setup: () => void;
  environmentQuery: { error: unknown; data: unknown };
  v2Item: (kind: string, fields: Record<string, unknown>) => { item: object };
  CREATED_AT: string;
  work: (id: string, entry: Record<string, unknown>) => Entry;
  renderTimeline: (entries: readonly Entry[]) => Promise<TimelineScreen>;
  message: (
    text: string,
    overrides?: Partial<Extract<Entry, { kind: "message" }>["message"]>,
    id?: string,
  ) => Entry;
  click: (element: HTMLElement) => Promise<void>;
  renderElement: (element: ReactElement) => Promise<TimelineScreen>;
  baseProps: () => Omit<TimelineProps, "timelineEntries">;
}) {
  describe("MessagesTimeline work rows", () => {
    it("folds adjacent reports and FYIs, shows result previews, and expands full FYI text", async () => {
      const reportDetails = (summary: string, preview: string, detail: string) => ({
        summary,
        preview,
        detail,
      });
      const report = reportDetails(
        'Thread "Worker" (reporter-1) finished',
        "Latest turn preview",
        "> 03:52Z  ← Check the tests  \n> → An earlier result is available.\n>\n> The retry case passed.",
      );
      const fyi = reportDetails(
        "Colleague",
        "A short note",
        "A short note\n\n**Full message was fetched on demand.**",
      );
      const first = {
        id: "reported",
        source: { kind: "reporting_thread", childThreadId: "reporter-1" },
        outcome: "completed",
        summary: report.summary,
        preview: report.preview,
        completedTurns: 12,
        fyiCount: 1,
        detailTruncated: true,
      };
      const second = {
        id: "fyi",
        source: { kind: "agent_fyi", threadId: "sender-1" },
        outcome: "updated",
        summary: fyi.summary,
        preview: fyi.preview,
        detailTruncated: true,
      };
      const notices = [first, second].map((notice) => {
        const projectedItem = v2Item("notification", {
          ...notice,
          updatedAt: DateTime.makeUnsafe(CREATED_AT),
        });
        return work(notice.id, {
          tone: "info",
          itemType: "notification",
          label: notice.summary,
          projectedItem,
          structuredPayload: projectedItem.item,
        });
      });
      setup();
      environmentQuery.error = null;
      environmentQuery.data = {
        item: {
          ...v2Item("notification", first).item,
          detail: report.detail,
        },
      };
      await using screen = await renderTimeline([message("Next prompt"), ...notices]);
      expect(screen.text()).not.toContain(first.preview);
      await click(screen.button("2 inbox messages"));
      expect(screen.text()).toContain("Finished 12 turns · 1 message");
      expect(screen.text()).toContain(first.preview);
      expect(screen.text()).toContain("Colleague · FYI · A short note");
      await click(screen.button(/Finished 12 turns/));
      await expect.element(screen.getByText(/Check the tests/)).toBeVisible();
      await expect.element(screen.getByText("The retry case passed.")).toBeVisible();
      await click(screen.button(/Finished 12 turns/));
      environmentQuery.data = {
        item: {
          ...v2Item("notification", second).item,
          detail: fyi.detail,
        },
      };
      expect(screen.text()).not.toContain("Full message was fetched on demand.");
      await click(screen.button(/Colleague · FYI · A short note/));
      await expect
        .element(screen.getByText("Full message was fetched on demand.", { exact: true }))
        .toBeVisible();
    });

    it.each(["Waiting for Codex quota", "Codex is paused"])(
      "replaces the working timer and start indicator while the timeline says %s",
      async (codexHoldLabel) => {
        const starting = "Starting Codex";
        const props = {
          ...baseProps(),
          timelineEntries: [message("Start a Codex task")],
          isWorking: true,
          activeTurnStartedAt: CREATED_AT,
          providerStartingLabel: starting,
        };
        await using screen = await renderElement(<MessagesTimeline {...props} />);
        await expect.poll(screen.text).toContain("Working for");
        await expect.poll(screen.text).toContain(starting);

        await screen.rerender(<MessagesTimeline {...props} codexHoldLabel={codexHoldLabel} />);
        await expect.poll(screen.text).toContain(codexHoldLabel);
        expect(screen.text()).not.toContain("Working for");
        expect(screen.text()).not.toContain(starting);

        await screen.rerender(<MessagesTimeline {...props} />);
        await expect.poll(screen.text).toContain("Working for");
        await expect.poll(screen.text).toContain(starting);
        expect(screen.text()).not.toContain(codexHoldLabel);
      },
    );
  });
  describe("MessagesTimeline scroll position", () => {
    const tall = (index: number) =>
      message(
        `Message ${index}\n\n${"Long paragraph. ".repeat(80)}`,
        { role: "assistant" },
        `message-${index}`,
      );
    const tallEntries = Array.from({ length: 12 }, (_, index) => tall(index));

    async function waitForList(props: ReturnType<typeof baseProps>) {
      await vi.waitFor(() => {
        const viewport = props.listRef.current?.getScrollableNode();
        expect(viewport?.scrollHeight ?? 0).toBeGreaterThan(viewport?.clientHeight ?? 0);
      });
      return props.listRef.current!.getScrollableNode()!;
    }
    it("restores a manual reading position after reopening and switching threads", async () => {
      const props = baseProps();
      const positions: boolean[] = [];
      const onIsAtEndChange = (atEnd: boolean) => {
        positions.push(atEnd);
      };
      const defaultRoute = props.routeThreadKey;
      function Chat({ routeThreadKey = defaultRoute }: { routeThreadKey?: string }) {
        const [liveFollowEnabled, setLiveFollowEnabled] = useState(true);
        // The chat view releases follow for viewport navigation, including restores.
        return (
          <MessagesTimeline
            {...props}
            routeThreadKey={routeThreadKey}
            timelineEntries={tallEntries}
            liveFollowEnabled={liveFollowEnabled}
            onViewportAttach={(viewport) =>
              viewport.subscribe(() => {
                setLiveFollowEnabled(false);
                viewport.followReleased();
              })
            }
            onIsAtEndChange={onIsAtEndChange}
          />
        );
      }
      await using initial = await renderElement(<Chat />);
      const viewport = await waitForList(props);
      await vi.waitFor(() => expect(positions).toContain(true));
      await vi.waitFor(() => expect(readTimelinePosition(props.routeThreadKey)?.atEnd).toBe(true));

      await userEvent.wheel(viewport, { delta: { y: -600 } });
      await act(() => viewport.dispatchEvent(new Event("scroll")));
      await vi.waitFor(() => expect(readTimelinePosition(props.routeThreadKey)?.atEnd).toBe(false));
      const offset = viewport.scrollTop;
      await initial.unmount();
      expect(readTimelinePosition(props.routeThreadKey)).toMatchObject({
        atEnd: false,
        scrollOffset: offset,
      });

      const timeline = (routeThreadKey: string) => <Chat routeThreadKey={routeThreadKey} />;
      positions.length = 0;
      await using reopened = await renderElement(timeline(props.routeThreadKey));
      const reopenedViewport = await waitForList(props);
      await vi.waitFor(() =>
        expect(Math.abs(reopenedViewport.scrollTop - offset)).toBeLessThanOrEqual(1),
      );
      // Scroll reporting resumes after the restore releases the viewport.
      await vi.waitFor(async () => {
        await act(() => reopenedViewport.dispatchEvent(new Event("scroll")));
        expect(positions).toContain(false);
      });
      expect(readTimelinePosition(props.routeThreadKey)?.atEnd).toBe(false);

      await reopened.rerender(timeline(`${props.routeThreadKey}-other`));
      await vi.waitFor(() =>
        expect(
          reopenedViewport.scrollHeight -
            reopenedViewport.clientHeight -
            reopenedViewport.scrollTop,
        ).toBeLessThanOrEqual(1),
      );
      await reopened.rerender(timeline(props.routeThreadKey));
      await vi.waitFor(() =>
        expect(Math.abs(reopenedViewport.scrollTop - offset)).toBeLessThanOrEqual(1),
      );
    });
  });
}
