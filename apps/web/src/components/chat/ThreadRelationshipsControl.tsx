import { useAtomValue } from "@effect/atom-react";
import { threadKey } from "@t3tools/client-runtime/state/entities";
import { ThreadDetailsControl } from "./ThreadDetailsControl";
import { ThreadHoverCardPopup } from "../ThreadHoverCard";
import { ThreadDetailsSection } from "./ThreadDetailsSection";
import { SectionHeaderStatus } from "../ui/collapsible-section-header";
import { SubagentTooltipContent } from "./SubagentTooltipContent";
import { PullRequestGlyph } from "../pullRequest/pullRequestIcons";
import { scopedThreadKey, scopeThreadRef } from "@t3tools/client-runtime/environment";
import {
  deriveWorkflowGroups,
  projectedSubagentsToRuntime,
} from "@t3tools/client-runtime/state/subagentRuntime";
import { formatSubagentDisplayTitle } from "@t3tools/client-runtime/state/subagent-display";
import type { EnvironmentThreadShell } from "@t3tools/client-runtime/state/shell";
import { deriveProviderSubagentStatus } from "@t3tools/client-runtime/state/thread-execution";
import {
  deriveThreadRelationshipGraph,
  immediateThreadRelationships,
  isParentThreadRelationship,
  threadRelationshipRowStatus,
  orderWebThreadLineageRows,
  resolveMergeBackTargetThreadId,
  selectLatestSubagentsByChildThread,
  type ThreadRelationshipEdge,
  type ThreadRelationshipWalkRow,
} from "@t3tools/client-runtime/state/thread-relationships";
import { isPreferredRemoteSubagent } from "@t3tools/client-runtime/state/thread-subagents";
import {
  canDetachThreadProviderSession,
  resolveLatestMergeBackRun,
} from "@t3tools/client-runtime/state/thread-workflows";
import { childHasOwnWork, childWait } from "@t3tools/client-runtime/state/childWait";
import {
  relatedThreadWait,
  stalledRollupLabel,
  type SubagentWait,
  subagentWaitDetail,
  subagentWaitStatusLabel,
} from "@t3tools/client-runtime/state/claudeKeepWarm";
import { NodeId, type EnvironmentId, type ThreadId } from "@t3tools/contracts/baseSchemas";
import type { ScopedThreadRef } from "@t3tools/contracts/environment";
import {
  canStopNativeSubagent,
  isProviderNativeSubagentThread,
  type OrchestrationV2DelegatedFrom,
  type OrchestrationV2RemoteTaskChild,
  type OrchestrationV2Subagent,
  type OrchestrationV2ThreadShell,
} from "@t3tools/contracts/orchestrationV2";
import type { ServerProvider } from "@t3tools/contracts/server";
import { deriveSubagentElapsedMs } from "@t3tools/shared/orchestrationTiming";
import * as Arr from "effect/Array";
import * as DateTime from "effect/DateTime";
import { useNavigate, useRouter } from "@tanstack/react-router";
import {
  ArrowRightIcon,
  BotIcon,
  ChevronDownIcon,
  CornerLeftUpIcon,
  GitForkIcon,
  MessagesSquareIcon,
  MoreHorizontalIcon,
  PanelRightIcon,
  PlusIcon,
  SquareIcon,
  UnplugIcon,
} from "lucide-react";
import { msg, T, useGT, useMessages, Var, plural, part } from "gt-react";
import { memo, useRef, useState, type ComponentProps, type ReactNode, Fragment } from "react";
import type { MessageResolver } from "~/i18n/messages";

import { useArchivedThreadSnapshots } from "../../lib/archivedThreadsState";
import { buildThreadRouteParams } from "../../threadRoutes";
import { formatUpcomingTimestamp } from "../../timestampFormat";
import type { SideThreadOpenIntent } from "@t3tools/client-runtime/side-thread";
import { readLinkedThreadOpen, useLinkedThreadOpener } from "../../state/linkedThreadView";
import {
  useProjects,
  useQuietThreadProjection,
  useQuietThreadShellSelector,
  useThreadRelationshipShells,
  useReopenedRemoteTasks,
  useHiddenThreadKeys,
  useAnyEnvironmentHiding,
  useSubagentChildShellsComplete,
  useThreadHasSubagents,
} from "../../state/entities";
import {
  useEnvironmentConnected,
  useEnvironmentLabel,
  useEnvironmentProvidersIgnoringCheckedAt,
} from "../../state/environments";
import { serverEnvironment } from "../../state/server";
import { useSubagentWaits } from "../../state/subagentWaits.fork";
import {
  applyProviderInstanceSettings,
  deriveProviderInstanceEntries,
  hasInstanceBadge,
} from "../../providerInstances";
import { threadEnvironment } from "../../state/threads";
import { orchestrationEnvironment, threadTitlesRead } from "../../state/orchestration";
import { useAtomCommand } from "../../state/use-atom-command";
import { useEnvironmentQuery } from "../../state/query";
import {
  descendantRunStatus,
  firstLimitUntil,
  useNestedSubagentTree,
} from "../../state/nestedSubagents.fork";
import { AgentElapsed } from "./AgentElapsed";
import { ThreadRelationshipIcon, threadRelationshipStatusLabel } from "./ThreadRelationshipIcon";
import { ThreadLineageWorkflowRow } from "./ThreadLineageWorkflowRow";
import { ThreadLineageNestedRows } from "./ThreadLineageNestedRows.fork";
import { reconcileProjectedSubagent } from "./threadSubagentsPanel.logic";
import { useSideThreadTrigger } from "../../hooks/useSideThreadTrigger";
import { useStableCallback } from "../../hooks/useStableCallback";
import { useClientSettings } from "../../hooks/useSettings";
import { useOwnerWindow } from "../../lib/ownerWindow";
import { requestWorkspaceFocus } from "../../lib/workspaceFocus";
import { openSideThread, resolveThreadOpenRoute } from "../../lib/sideChatPane";
import {
  rightPanelHostRef,
  selectThreadRightPanelState,
  useRightPanelStore,
  withoutConversationSurfaces,
} from "../../rightPanelStore";

import { Menu, MenuItem, MenuPopup, MenuTrigger } from "../ui/menu";
import { Tooltip, TooltipPopup, TooltipProvider, TooltipTrigger } from "../ui/tooltip";
import { SharedTooltipTrigger } from "../ui/shared-tooltip";
import { toastManager } from "../ui/toast";
import { Spinner } from "../ui/spinner";
import { cn } from "~/lib/utils";
import { textDirection } from "~/textDirection";
import {
  THREAD_DETAILS_PANEL_CHEVRON_CLASS,
  THREAD_DETAILS_PANEL_ICON_CLASS,
  THREAD_DETAILS_PANEL_LABEL_CLASS,
  THREAD_DETAILS_PANEL_SPLIT_GROUP_CLASS,
  THREAD_DETAILS_PANEL_ROW_CONTENT_CLASS,
  THREAD_DETAILS_PANEL_SPLIT_SEPARATOR_CLASS,
} from "./threadDetailsPanelStyles";
import {
  currentLinkedTasks,
  reconcileLocalLineageTasks,
  sortLineageSectionRows,
} from "./lineageRowOrder.fork";

const THREAD_LINEAGE_INITIAL_COUNT = 6;
const THREAD_LINEAGE_PAGE_COUNT = 12;

function resolveThreadLineageWindow<Row>(
  rows: ReadonlyArray<Row>,
  visibleCount: number,
): { readonly visibleRows: ReadonlyArray<Row>; readonly hiddenCount: number } {
  const visibleRows = rows.slice(0, visibleCount);
  return { visibleRows, hiddenCount: rows.length - visibleRows.length };
}

function ThreadLineageRowList(props: {
  readonly hiddenCount: number;
  readonly onShowMore: () => void;
  readonly children: ReactNode;
}) {
  const gt = useGT();
  const listRef = useRef<HTMLUListElement>(null);
  const showMore = () => {
    const exhausting = props.hiddenCount <= THREAD_LINEAGE_PAGE_COUNT;
    props.onShowMore();
    // The button unmounts on the final page; focus the list so focus isn't dropped.
    if (exhausting) listRef.current?.focus({ preventScroll: true });
  };
  return (
    <>
      {/* ScrollArea's max-height viewport measures badly inside this scrolling panel. */}
      <ul
        ref={listRef}
        tabIndex={-1}
        aria-label={gt`Related threads`}
        className="m-0 max-h-[13.5rem] list-none overflow-y-auto p-0 outline-none focus-visible:ring-2 focus-visible:ring-inset focus-visible:ring-ring/70 has-data-workflow-expanded:max-h-[min(28rem,55dvh)]"
      >
        {props.children}
      </ul>
      {props.hiddenCount > 0 ? (
        <button
          type="button"
          onClick={showMore}
          className={`flex h-8 w-full cursor-pointer items-center rounded-lg ${THREAD_DETAILS_PANEL_ROW_CONTENT_CLASS} text-sm font-medium text-muted-foreground/70 hover:bg-black/[0.055] hover:text-foreground/80 dark:hover:bg-white/[0.075]`}
        >
          <PlusIcon aria-hidden className="size-4 shrink-0" />
          <T>
            Show <Var>{Math.min(props.hiddenCount, THREAD_LINEAGE_PAGE_COUNT)}</Var> more
          </T>
        </button>
      ) : null}
    </>
  );
}

type RemoteSubagent = OrchestrationV2Subagent & {
  readonly remoteChild: OrchestrationV2RemoteTaskChild;
};

/** A task delegated to a linked environment has no thread here, so it gets its own row kind. */
type LineageRow = ThreadRelationshipWalkRow | { readonly remote: RemoteSubagent };

function lineageHeading(
  title: string,
  gt: ReturnType<typeof useGT>,
  { running, nested = 0, stalled }: { running: number; nested?: number; stalled: string | null },
): string {
  return [
    title,
    running > 0 ? gt`${{ count: running }} running` : null,
    nested > 0
      ? gt({
          context: "running agents started by this thread's subagents, or deeper",
        })`${plural({ count: nested }, { one: part`${{ count: nested }} nested`, other: part`${{ count: nested }} nested` })}`
      : null,
    stalled,
  ]
    .filter((part) => part !== null)
    .join(" · ");
}

const lineageRowStatus = (row: LineageRow) =>
  "remote" in row ? row.remote.status : row.edge.status;

const isFinishedAgentStatus = (status: string | null | undefined) =>
  ["completed", "failed", "error", "cancelled", "interrupted", "idle"].includes(status ?? "");

function ThreadLineageGroup<Row extends LineageRow>(props: {
  readonly label: string | null;
  readonly rows: ReadonlyArray<Row>;
  readonly expanded: boolean;
  readonly onExpandedChange?: ((expanded: boolean) => void) | undefined;
  readonly showActivityCounts?: boolean;
  /** Fork: a stalled row's router wait, for counting stalled and held apart. */
  readonly waitOf: (row: Row) => SubagentWait | undefined;
  readonly children: (rows: ReadonlyArray<Row>) => ReactNode;
}) {
  const gt = useGT();
  const m = useMessages();
  const [uncontrolledExpanded, setUncontrolledExpanded] = useState(props.expanded);
  const expanded = props.onExpandedChange ? props.expanded : uncontrolledExpanded;
  const [visibleCount, setVisibleCount] = useState(THREAD_LINEAGE_INITIAL_COUNT);
  const { visibleRows, hiddenCount } = resolveThreadLineageWindow(props.rows, visibleCount);
  const failedCount = props.rows.filter((row) => {
    const status = lineageRowStatus(row);
    return status === "failed" || status === "error";
  }).length;
  const running = props.showActivityCounts
    ? props.rows.filter((row) => lineageRowStatus(row) === "running").length
    : 0;
  const stalledRows = props.showActivityCounts
    ? props.rows.filter((row) => lineageRowStatus(row) === "stalled")
    : [];
  if (props.rows.length === 0) return null;
  return (
    <div>
      {props.label ? (
        <ThreadDetailsControl
          aria-expanded={expanded}
          onClick={() => {
            const next = !expanded;
            if (props.onExpandedChange) props.onExpandedChange(next);
            else setUncontrolledExpanded(next);
          }}
        >
          <BotIcon aria-hidden className={THREAD_DETAILS_PANEL_ICON_CLASS} />
          <span className={cn(THREAD_DETAILS_PANEL_LABEL_CLASS, "min-w-0 flex-1 truncate")}>
            {props.label}
          </span>
          {expanded ? null : (
            <span className="shrink-0 text-xs font-normal tabular-nums text-muted-foreground">
              {props.rows.length}
            </span>
          )}
          {running > 0 ? (
            <SectionHeaderStatus tone="running">{gt`${{ count: running }} running`}</SectionHeaderStatus>
          ) : null}
          {stalledRows.length > 0 ? (
            <SectionHeaderStatus tone="stalled">
              {stalledRollupLabel(stalledRows.map(props.waitOf), m)}
            </SectionHeaderStatus>
          ) : null}
          {failedCount > 0 ? (
            <SectionHeaderStatus>
              <T>
                <Var>{failedCount}</Var> failed
              </T>
            </SectionHeaderStatus>
          ) : null}
          <ChevronDownIcon
            aria-hidden
            className={cn(
              THREAD_DETAILS_PANEL_CHEVRON_CLASS,
              "transition-transform",
              !expanded && "-rotate-90",
            )}
          />
        </ThreadDetailsControl>
      ) : null}
      {expanded ? (
        <ThreadLineageRowList
          hiddenCount={hiddenCount}
          onShowMore={() => setVisibleCount((count) => count + THREAD_LINEAGE_PAGE_COUNT)}
        >
          {props.children(visibleRows)}
        </ThreadLineageRowList>
      ) : null}
    </div>
  );
}

function relationshipHint(
  edge: ThreadRelationshipEdge,
  currentThreadId: ThreadId,
  sideChat: boolean,
  resolve: MessageResolver,
) {
  if (sideChat) return resolve(msg("Open side chat"));
  if (edge.kind === "transfer") return resolve(msg("Open context transfer in this chat"));
  if (edge.kind === "report") {
    return edge.sourceThreadId === currentThreadId
      ? resolve(msg("Open reporting thread"))
      : resolve(msg("Open the thread this one reports to"));
  }
  if (edge.kind === "subagent") {
    return edge.sourceThreadId === currentThreadId
      ? resolve(msg("Open subagent"))
      : resolve(msg("Open parent agent in this chat"));
  }
  return edge.sourceThreadId === currentThreadId
    ? resolve(msg("Open fork in this chat"))
    : resolve(msg("Open parent thread in this chat"));
}

function relationshipThreadTitle(input: {
  readonly title: string;
  readonly isSubagent: boolean;
}): string {
  if (!input.isSubagent) return input.title;
  return formatSubagentDisplayTitle(input.title);
}

/** The full title, since the row truncates it, with what a click does. */
function LineageTooltipContent(props: { readonly title: string; readonly hint: string }) {
  return (
    <>
      <span className="block font-medium" dir={textDirection(props.title)}>
        {props.title}
      </span>
      <span className="block text-muted-foreground">{props.hint}</span>
    </>
  );
}

function LineageSubagentTooltip({
  childRef,
  ...props
}: Omit<ComponentProps<typeof SubagentTooltipContent>, "provider"> & {
  readonly childRef: ScopedThreadRef;
}) {
  // Idle children may be omitted from the shell. Read their family only while the card is open.
  const family = useEnvironmentQuery(
    props.origin === "app_owned" && props.childThread === undefined
      ? orchestrationEnvironment.threadFamily({
          environmentId: childRef.environmentId,
          input: { threadId: childRef.threadId },
        })
      : null,
  );
  const child =
    props.childThread ?? family.data?.threads.find((thread) => thread.id === childRef.threadId);
  const selection = props.origin === "app_owned" ? child?.modelSelection : undefined;
  const providerInstanceId = selection?.instanceId ?? props.providerInstanceId;
  const provider = props.providers?.find((provider) => provider.instanceId === providerInstanceId);
  return (
    <SubagentTooltipContent
      {...props}
      model={selection?.model ?? props.model}
      providerInstanceId={providerInstanceId}
      modelSelection={selection ?? props.modelSelection}
      provider={provider}
      driver={provider?.driver ?? props.driver}
      childThread={child}
    />
  );
}

const selectStalledSubagentIds = (shell: EnvironmentThreadShell | null) =>
  shell?.stalledSubagentThreadIds;
const selectShellTitle = (shell: { readonly title: string } | null) =>
  shell === null ? null : shell.title;

/**
 * A task delegated to a linked environment. It has no thread here, so it opens the thread there:
 * in place when this client is connected to that environment, else read-only through this one.
 */
function RemoteSubagentRow(props: {
  readonly agent: RemoteSubagent;
  /** The thread that delegated the task; its environment holds the link and its panel shows the read. */
  readonly parentRef: ScopedThreadRef;
  readonly provider: ServerProvider | undefined;
  readonly anyInstanceBadge: boolean;
}) {
  const gt = useGT();
  const m = useMessages();
  const { remoteChild } = props.agent;
  const childRef = scopeThreadRef(remoteChild.environmentId, remoteChild.threadId);
  const childTitle = useQuietThreadShellSelector(childRef, selectShellTitle);
  const connected = useEnvironmentConnected(remoteChild.environmentId);
  const titles = useEnvironmentQuery(
    connected && childTitle === null
      ? orchestrationEnvironment.threadTitles({
          environmentId: childRef.environmentId,
          input: { threadIds: [childRef.threadId] },
        })
      : null,
  );
  const status =
    props.agent.status === "idle" && props.agent.result === null ? "stalled" : props.agent.status;
  const failed = status === "failed";
  const timing = {
    status: props.agent.status,
    startedAt: props.agent.startedAt ? DateTime.formatIso(props.agent.startedAt) : null,
    completedAt: props.agent.completedAt ? DateTime.formatIso(props.agent.completedAt) : null,
  };
  const showElapsed =
    status !== "stalled" &&
    status !== "pending" &&
    !failed &&
    deriveSubagentElapsedMs(timing, 0) !== null;
  const title = relationshipThreadTitle({
    title: childTitle ?? titles.data?.[childRef.threadId] ?? props.agent.title ?? gt`Subagent`,
    isSubagent: true,
  });
  const opener = useLinkedThreadOpener(props.parentRef, remoteChild, title);
  const trigger = useSideThreadTrigger();
  return (
    <li className="group relative flex h-8 items-center rounded-lg">
      <Tooltip>
        <TooltipTrigger
          delay={200}
          render={
            <ThreadDetailsControl
              size="sm"
              variant="ghost"
              part="row"
              {...(opener ? trigger(opener.open, { panel: opener.mode === "linked" }) : {})}
            />
          }
        >
          <ThreadRelationshipIcon
            // The task's own driver here is only a "remote" label.
            driver={props.provider?.driver}
            provider={props.provider}
            anyInstanceBadge={props.anyInstanceBadge}
            fallbackIcon={BotIcon}
            status={status === "pending" ? "queued" : status}
          />
          <span className="min-w-0 flex-1">
            <span
              className="block truncate text-left text-sm font-medium leading-4 text-foreground/85"
              dir={textDirection(title)}
            >
              {title}
            </span>
          </span>
          <span
            className={`flex max-w-1/2 shrink-0 gap-1 text-2xs ${failed ? "text-destructive" : "text-muted-foreground"}`}
          >
            <span className="truncate">
              <T>
                on <Var>{remoteChild.label}</Var>
              </T>
            </span>
            <span className="shrink-0 tabular-nums">
              ·{" "}
              {showElapsed ? (
                <AgentElapsed
                  environmentId={props.parentRef.environmentId}
                  agent={timing}
                  compact
                />
              ) : (
                threadRelationshipStatusLabel(status, m)
              )}
            </span>
          </span>
        </TooltipTrigger>
        <TooltipPopup side="left">
          <LineageTooltipContent
            title={title}
            hint={
              opener?.mode === "linked"
                ? gt`Read the thread on ${{ label: remoteChild.label }}`
                : gt`Open on ${{ label: remoteChild.label }}`
            }
          />
        </TooltipPopup>
      </Tooltip>
    </li>
  );
}

/**
 * The thread on a linked environment whose agent delegated this one. It opens
 * there when this client is connected to that environment, else read-only.
 */
function DelegatedFromRow(props: {
  readonly childRef: ScopedThreadRef;
  readonly delegatedFrom: OrchestrationV2DelegatedFrom;
  readonly fallbackLabel: string | undefined;
  readonly anyInstanceBadge: boolean;
}) {
  const gt = useGT();
  const navigate = useNavigate();
  const router = useRouter();
  const { delegatedFrom } = props;
  const environmentLabel = useEnvironmentLabel(delegatedFrom.environmentId);
  const parentRef = scopeThreadRef(delegatedFrom.environmentId, delegatedFrom.threadId);
  // The title it had at delegation, until this client sees the parent itself.
  const parentTitle = useQuietThreadShellSelector(parentRef, selectShellTitle);
  const readParent = useAtomCommand(threadTitlesRead);
  const [opening, setOpening] = useState(false);
  const label = environmentLabel ?? props.fallbackLabel;
  const title = parentTitle ?? delegatedFrom.title;
  const opener = useLinkedThreadOpener(props.childRef, { ...parentRef, label: label ?? "" }, title);
  // The parent may have been deleted there since delegation, and the shell can't
  // tell a deleted parent from one this client never loaded, so ask its environment.
  const openParent = async () => {
    if (opening) return;
    setOpening(true);
    const location = router.latestLocation;
    const result = await readParent({
      environmentId: delegatedFrom.environmentId,
      input: { threadIds: [delegatedFrom.threadId] },
    });
    setOpening(false);
    // The read can outlast the user's stay on this thread; a late answer must not pull them back.
    if (router.latestLocation !== location) return;
    if (result._tag === "Failure") {
      toastManager.add({ type: "error", title: gt`Could not open the parent thread` });
      return;
    }
    // Deleted and unknown threads are absent from the titles.
    if (result.value[delegatedFrom.threadId] === undefined) {
      toastManager.add({ type: "info", title: gt`The parent thread was deleted` });
      return;
    }
    void navigate({
      to: "/$environmentId/$threadId",
      params: buildThreadRouteParams(parentRef),
    });
  };
  // Being delegated here took no link from here, so without one this client has to connect there.
  const openUnconnected = async () => {
    const location = router.latestLocation;
    const open = await readLinkedThreadOpen(props.childRef.environmentId, parentRef.environmentId);
    if (router.latestLocation !== location) return;
    if (open === "linked") opener?.open("main");
    else {
      void navigate({ to: "/$environmentId/$threadId", params: buildThreadRouteParams(parentRef) });
    }
  };
  return (
    <li className="group relative flex h-8 items-center rounded-lg">
      <Tooltip>
        <TooltipTrigger
          delay={200}
          render={
            <ThreadDetailsControl
              size="sm"
              variant="ghost"
              part="row"
              onClick={() => {
                if (opener?.mode === "linked") void openUnconnected();
                else void openParent();
              }}
            />
          }
        >
          <ThreadRelationshipIcon
            anyInstanceBadge={props.anyInstanceBadge}
            fallbackIcon={CornerLeftUpIcon}
            status={null}
          />
          <span className="min-w-0 flex-1">
            <span
              className="block truncate text-left text-sm font-medium leading-4 text-foreground/85"
              dir={textDirection(title)}
            >
              {title}
            </span>
          </span>
          {label ? (
            <span className="max-w-1/2 shrink-0 truncate text-2xs text-muted-foreground">
              <T>
                on <Var>{label}</Var>
              </T>
            </span>
          ) : null}
        </TooltipTrigger>
        <TooltipPopup side="left">
          <LineageTooltipContent
            title={title}
            hint={
              label
                ? gt`Open parent agent on ${{ label }}`
                : gt`Open parent agent on a linked environment`
            }
          />
        </TooltipPopup>
      </Tooltip>
    </li>
  );
}

// Memoized: ancestors re-render on every environment config push, and its props are all primitives.
export const ThreadRelationshipsPanel = memo(function ThreadRelationshipsPanel(props: {
  readonly environmentId: EnvironmentId;
  readonly threadId: ThreadId;
  readonly showLineage: boolean;
  readonly showSideChats: boolean;
}) {
  const gt = useGT();
  const m = useMessages();
  const ref = scopeThreadRef(props.environmentId, props.threadId);
  const projection = useQuietThreadProjection(ref)?.projection ?? null;
  const stalledSubagentIds = useQuietThreadShellSelector(ref, selectStalledSubagentIds);
  const providersByEnvironment = useEnvironmentProvidersIgnoringCheckedAt();
  const settings = useAtomValue(serverEnvironment.settingsValueAtom(props.environmentId));
  const relationshipShells = useThreadRelationshipShells(ref);
  const nestedTree = useNestedSubagentTree(ref);
  const subagentWaits = useSubagentWaits(props.environmentId);
  const timestampFormat = useClientSettings((settings) => settings.timestampFormat);
  const threadHasSubagents = useThreadHasSubagents(ref);
  const childShellsComplete = useSubagentChildShellsComplete(ref);
  const hiddenKeys = useHiddenThreadKeys();
  const hidingAnywhere = useAnyEnvironmentHiding();
  const allProjects = useProjects();
  const archived = useArchivedThreadSnapshots([props.environmentId]);
  const archivedShells = archived.snapshots.find(
    (entry) => entry.environmentId === props.environmentId,
  )?.snapshot.threads;
  const currentThread =
    projection?.thread ??
    relationshipShells.find((thread) => thread.id === props.threadId) ??
    archivedShells?.find((thread) => thread.id === props.threadId);
  const parentThreadId =
    currentThread?.forkedFrom?.type === "run"
      ? currentThread.forkedFrom.threadId
      : currentThread?.lineage.parentThreadId;
  const parentShell = parentThreadId
    ? (relationshipShells.find((thread) => thread.id === parentThreadId) ??
      archivedShells?.find((thread) => thread.id === parentThreadId))
    : undefined;
  const parentRef =
    parentShell && isProviderNativeSubagentThread(parentShell)
      ? scopeThreadRef(props.environmentId, parentShell.id)
      : null;
  const parentProjection = useQuietThreadProjection(parentRef)?.projection;
  const navigate = useNavigate();
  const view = useOwnerWindow();
  const subagentsOpen = useRightPanelStore((state) => {
    const stored = selectThreadRightPanelState(state.byThreadKey, rightPanelHostRef(ref));
    const panel = view !== window ? withoutConversationSurfaces(stored) : stored;
    return panel.isOpen && panel.activeSurfaceId === "subagents";
  });
  const toggleSubagents = () => {
    const panels = useRightPanelStore.getState();
    if (subagentsOpen) {
      panels.setMaximized(rightPanelHostRef(ref), false);
      panels.close(ref);
      // Closing the panel can remount this button in the inline details card.
      requestWorkspaceFocus(
        {
          area: "details",
          selector: '[data-thread-details-panel="inline"] [data-lineage-subagents]',
        },
        view.document,
      );
    } else {
      panels.open(ref, "subagents");
    }
  };
  const onToggleSubagents = useStableCallback(toggleSubagents);
  const trigger = useSideThreadTrigger();
  const mergeBack = useAtomCommand(threadEnvironment.mergeBack);
  const stopSession = useAtomCommand(threadEnvironment.stopSession);
  const interruptTurn = useAtomCommand(threadEnvironment.interruptTurn);
  const stopWorkflowCommand = useAtomCommand(orchestrationEnvironment.stopWorkflow);
  const canOperateWorkflow = useAtomValue(
    orchestrationEnvironment.stopWorkflow.permissionAtom(props.environmentId),
  );
  const [busyAction, setBusyAction] = useState<"merge" | "detach" | null>(null);
  const mergeErrorToastId = useRef<string | null>(null);
  const detachErrorToastId = useRef<string | null>(null);
  const [stoppingId, setStoppingId] = useState<string | null>(null);
  const [expandedPreviousKey, setExpandedPreviousKey] = useState<string | null>(null);
  const threadScopeKey = scopedThreadKey(ref);
  const previousExpanded = expandedPreviousKey === threadScopeKey;
  // Derive graphs after hooks to preserve their compiler cache.
  const providers = providersByEnvironment.get(props.environmentId);
  const derivedProviderEntries = deriveProviderInstanceEntries(providers ?? []);
  const providerEntries = settings
    ? applyProviderInstanceSettings(
        derivedProviderEntries,
        settings,
        currentThread?.projectId ?? null,
      )
    : derivedProviderEntries;
  const projects = allProjects.filter((project) => project.environmentId === props.environmentId);
  const parentNativeStatus = parentProjection
    ? deriveProviderSubagentStatus(parentProjection)?.status
    : undefined;
  const isHiddenRelation = (threadId: ThreadId) =>
    hiddenKeys.has(threadKey({ environmentId: props.environmentId, threadId }));
  const liveShellById = new Map(relationshipShells.map((thread) => [thread.id, thread]));
  const tasks = projection?.subagents ?? [];
  // Use raw task status so moving a child to Previous doesn't turn off its family query.
  const family = useEnvironmentQuery(
    props.showLineage &&
      tasks.some(
        (task) =>
          task.origin === "app_owned" &&
          task.childThreadId !== null &&
          !liveShellById.has(task.childThreadId) &&
          !isHiddenRelation(task.childThreadId) &&
          (previousExpanded || !isFinishedAgentStatus(task.status)),
      )
      ? orchestrationEnvironment.threadFamily({
          environmentId: props.environmentId,
          input: { threadId: props.threadId },
        })
      : null,
  );
  const familyShellById = new Map(
    (family.data?.threads ?? []).map((thread) => [thread.id, thread]),
  );
  const childShell = (id: ThreadId) => liveShellById.get(id) ?? familyShellById.get(id);
  const projected = reconcileLocalLineageTasks(tasks, childShell);
  const runtimeSubagents = projectedSubagentsToRuntime(projected);
  const byId = new Map(runtimeSubagents.map((agent) => [agent.id, agent]));
  const subagentsByThreadId = new Map(
    [...selectLatestSubagentsByChildThread(projected).entries()].map(
      ([childThreadId, subagent]) => [
        childThreadId,
        {
          ...byId.get(subagent.id)!,
          id: subagent.id,
          threadId: subagent.threadId,
          runId: subagent.runId,
          nativeTaskRef: subagent.nativeTaskRef,
          nativeStatus: subagent.status,
          parked: subagent.status === "idle" && subagent.parked === true,
          driver: subagent.driver,
          providerInstanceId: subagent.providerInstanceId,
          origin: subagent.origin,
          modelSelection: subagent.modelSelection,
        },
      ],
    ),
  );
  const workflowGroupsById = new Map(
    deriveWorkflowGroups(runtimeSubagents, m).map((group) => [group.workflow.id, group]),
  );
  const shells: ReadonlyArray<OrchestrationV2ThreadShell> = [
    ...relationshipShells,
    ...(archivedShells ?? []),
  ];
  const graph = deriveThreadRelationshipGraph({
    threads: shells,
    projection: projection && { ...projection, subagents: projected },
  });
  const rowWait = (row: LineageRow): SubagentWait | undefined =>
    "remote" in row
      ? undefined
      : relatedThreadWait(row.threadId, graph.nodes.get(row.threadId)?.thread, subagentWaits);
  // While hiding, an unloaded parent, fork or transfer may be hidden; unloaded subagent
  // children (idle, left out of the shell) follow this visible thread, so they stay.
  const isHiddenUnloadedRelation = (row: { threadId: ThreadId; edge: ThreadRelationshipEdge }) =>
    hidingAnywhere &&
    graph.nodes.get(row.threadId)?.missing === true &&
    (row.edge.kind !== "subagent" || isParentThreadRelationship(row.edge, props.threadId));
  const currentProject = projects.find((project) => project.id === currentThread?.projectId);
  const latestMergeBackRun = projection === null ? null : resolveLatestMergeBackRun(projection);
  const mergeTargetThreadId = resolveMergeBackTargetThreadId(projection);
  const relationshipRows = orderWebThreadLineageRows({
    graph,
    rows: immediateThreadRelationships(graph, props.threadId),
    currentThreadId: props.threadId,
    mergeTargetThreadId,
  })
    // The graph rebuilds missing parents from lineage, so filter the rows it returns.
    .filter((row) => !isHiddenRelation(row.threadId) && !isHiddenUnloadedRelation(row))
    .map((row) => {
      const agent =
        row.edge.kind === "subagent" && !isParentThreadRelationship(row.edge, props.threadId)
          ? subagentsByThreadId.get(row.threadId)
          : undefined;
      const workflowGroup = agent === undefined ? undefined : workflowGroupsById.get(agent.id);
      // A report edge carries the reporter's status. The owner's row reads its own shell.
      const ownStatus =
        row.edge.kind === "report"
          ? threadRelationshipRowStatus(graph, row)
          : (workflowGroup?.workflow.status ?? row.edge.status);
      const isChildAgent =
        row.edge.kind === "subagent" && !isParentThreadRelationship(row.edge, props.threadId);
      const belowStatus = isChildAgent
        ? descendantRunStatus(nestedTree.rowsByChild.get(row.threadId))
        : undefined;
      const descendantStatus = isFinishedAgentStatus(ownStatus) ? belowStatus : undefined;
      const status = descendantStatus ?? ownStatus;
      // Stalled children, and children waiting on a held subagent, read as stalled, not running.
      const childThread = graph.nodes.get(row.threadId)?.thread;
      const stalled =
        descendantStatus === undefined &&
        !isParentThreadRelationship(row.edge, props.threadId) &&
        !isFinishedAgentStatus(status) &&
        // A subagent T3 has not launched yet is still starting.
        (childThread?.startHeld != null ||
          (status === "running" &&
            (childThread?.keepWarmStalled === true ||
              stalledSubagentIds?.includes(row.threadId) === true)));
      // The parent's task can stay running or pending while its child only waits.
      const waitingStatus = () => {
        if (!isChildAgent || workflowGroup !== undefined || isFinishedAgentStatus(status))
          return status;
        if (belowStatus === "running") return status === "pending" ? "running" : status;
        const child = childShell(row.threadId) ?? childThread;
        const wait = childWait(child);
        if (
          wait?.kind === "limit" ||
          (belowStatus === "limited" && child != null && !childHasOwnWork(child))
        )
          return "limited";
        return status === "pending" || wait?.kind === "queued" ? "queued" : status;
      };
      const shownStatus = stalled ? "stalled" : waitingStatus();
      return shownStatus === row.edge.status
        ? row
        : { ...row, edge: { ...row.edge, status: shownStatus } };
    });
  const canMerge = mergeTargetThreadId !== null && latestMergeBackRun !== null;
  // The parent keeps a record of an agent whose thread is gone; the title lookup below tells a
  // deleted thread from one archived since the archived snapshot was read.
  const isAgentWithoutThread = ({ threadId, edge }: ThreadRelationshipWalkRow) =>
    childShellsComplete &&
    edge.kind === "subagent" &&
    !isParentThreadRelationship(edge, props.threadId) &&
    isFinishedAgentStatus(edge.status) &&
    graph.nodes.get(threadId)?.missing === true;
  const unlistedThreadIds = relationshipRows
    .filter(
      (row) =>
        !relationshipShells.some((thread) => thread.id === row.threadId) &&
        (row.edge.kind !== "subagent" ||
          isAgentWithoutThread(row) ||
          !subagentsByThreadId.get(row.threadId)?.title),
    )
    .map(({ threadId }) => threadId);
  const threadTitles = useEnvironmentQuery(
    unlistedThreadIds.length === 0
      ? null
      : orchestrationEnvironment.threadTitles({
          environmentId: props.environmentId,
          input: { threadIds: unlistedThreadIds },
        }),
  );
  const resolvedThreadTitles = threadTitles.data ?? {};
  // Transfers can outlive their endpoints, so wait for the lookup before rendering a transfer-only row.
  const visibleRelationships = relationshipRows.filter((row) => {
    const { threadId, edge } = row;
    // Help me write shows its own work outside the lineage panel.
    if (graph.nodes.get(threadId)?.thread?.lineage.promptHelper) return false;
    return (
      (edge.kind === "subagent" && !isAgentWithoutThread(row)) ||
      !unlistedThreadIds.includes(threadId) ||
      Object.hasOwn(resolvedThreadTitles, threadId) ||
      ((!threadTitles.isSuccess || threadTitles.isPending) &&
        (edge.kind !== "transfer" ||
          graph.nodes.get(threadId)?.missing !== true ||
          threadTitles.error !== null))
    );
  });
  const canDetach = projection ? canDetachThreadProviderSession(projection) : false;

  const {
    related = [],
    active = [],
    previous = [],
    sideChats = [],
    reportsTo = [],
    reporting = [],
  } = Arr.groupBy(visibleRelationships, ({ threadId, edge }) => {
    if (edge.kind === "report") {
      return edge.targetThreadId === props.threadId ? "reportsTo" : "reporting";
    }
    const isParent = isParentThreadRelationship(edge, props.threadId);
    if (!isParent && graph.nodes.get(threadId)?.thread?.lineage.sideChat === true)
      return "sideChats";
    if (edge.kind !== "subagent" || isParent) return "related";
    return isFinishedAgentStatus(edge.status) ? "previous" : "active";
  });
  const reopened = useReopenedRemoteTasks(ref);
  // Each follow-up sent to a linked thread is its own task; the thread gets one row, like local ones.
  const remoteByChild = new Map<string, RemoteSubagent>();
  const linkedTasks = (projection?.subagents ?? []).filter(
    (agent): agent is RemoteSubagent => agent.remoteChild !== undefined,
  );
  const linkedKey = ({ remoteChild }: RemoteSubagent) =>
    scopedThreadKey(scopeThreadRef(remoteChild.environmentId, remoteChild.threadId));
  for (const agent of currentLinkedTasks(linkedTasks, reopened, linkedKey)) {
    // A reopened task runs again; its recorded times belong to the earlier run.
    const remote = reopened.has(agent.id)
      ? { ...agent, status: "running" as const, startedAt: null }
      : agent;
    const key = linkedKey(remote);
    const current = remoteByChild.get(key);
    if (current === undefined || isPreferredRemoteSubagent(remote, current)) {
      remoteByChild.set(key, remote);
    }
  }
  const { remoteActive = [], remotePrevious = [] } = Arr.groupBy(
    [...remoteByChild.values()].map((remote) => ({ remote })),
    // Fork: an idle linked task with no result is held, not done, so it stays active as stalled.
    ({ remote }) =>
      (remote.status === "idle" && remote.result === null) || !isFinishedAgentStatus(remote.status)
        ? "remoteActive"
        : "remotePrevious",
  );
  const sortRows = <Row extends LineageRow>(
    rows: ReadonlyArray<Row>,
    options?: { readonly pinAncestry?: boolean },
  ) =>
    sortLineageSectionRows({
      rows,
      graph,
      subagentsByThreadId,
      ...(options?.pinAncestry ? { currentThreadId: props.threadId, mergeTargetThreadId } : {}),
    });
  const groups: ReadonlyArray<{
    id: string;
    label: string | null;
    rows: ReadonlyArray<LineageRow>;
    expanded: boolean;
    showActivityCounts?: boolean;
  }> = [
    { id: "related", label: null, rows: sortRows(related, { pinAncestry: true }), expanded: true },
    { id: "active", label: null, rows: sortRows([...active, ...remoteActive]), expanded: true },
    {
      id: "previous",
      label: gt`Previous agents`,
      rows: sortRows([...previous, ...remotePrevious]),
      expanded: previousExpanded,
    },
    { id: "reports-to", label: gt`Reports to`, rows: sortRows(reportsTo), expanded: true },
    {
      id: "reporting",
      label: gt`Reporting threads`,
      rows: sortRows(reporting),
      expanded: true,
      showActivityCounts: true,
    },
  ];
  const runningCount =
    (projection?.subagents.filter(
      (agent) =>
        agent.childThreadId === null &&
        agent.remoteChild === undefined &&
        agent.status === "running",
    ).length ?? 0) +
    active.filter(({ edge }) => edge.status === "running").length +
    remoteActive.filter(({ remote }) => remote.status === "running").length;
  const stalledWaits = [
    ...remoteActive.filter(({ remote }) => remote.status === "idle").map(() => undefined),
    ...active.filter(({ edge }) => edge.status === "stalled").map(rowWait),
  ];
  const stalledLabel = stalledWaits.length > 0 ? stalledRollupLabel(stalledWaits, m) : null;

  // A linked environment's agent may have delegated this thread from there.
  const delegatedFrom = currentThread?.delegatedFrom;

  const lineageVisible =
    props.showLineage &&
    (related.length > 0 ||
      reportsTo.length > 0 ||
      reporting.length > 0 ||
      active.length > 0 ||
      previous.length > 0 ||
      runningCount > 0 ||
      remoteActive.length > 0 ||
      remotePrevious.length > 0 ||
      threadHasSubagents ||
      delegatedFrom !== undefined ||
      // Disconnect lives in this heading, so a thread with only side chats still shows it.
      (canDetach && sideChats.length > 0));
  const sideChatsVisible = props.showSideChats && sideChats.length > 0;
  const runningSideChats = sideChats.filter(({ edge }) => edge.status === "running").length;
  const stalledSideChatWaits = sideChats
    .filter(({ edge }) => edge.status === "stalled")
    .map(rowWait);
  const stalledSideChats =
    stalledSideChatWaits.length > 0 ? stalledRollupLabel(stalledSideChatWaits, m) : null;

  if (!lineageVisible && !sideChatsVisible) {
    return null;
  }

  // Idle children can be omitted from the shell; opening one loads its own detail.
  const openThread = (threadId: ThreadId) => {
    const routeRef = resolveThreadOpenRoute(
      scopeThreadRef(props.environmentId, threadId),
      graph.nodes.get(threadId)?.thread ?? null,
      view !== window,
    );
    if (routeRef.threadId === ref.threadId) return;
    void navigate({
      to: "/$environmentId/$threadId",
      params: buildThreadRouteParams(routeRef),
    });
  };

  // A subagent or side chat of this thread opens beside it or in its place, as the click asks.
  const openSideThreadRow = (threadId: ThreadId, intent: SideThreadOpenIntent) => {
    openSideThread({
      threadRef: scopeThreadRef(props.environmentId, threadId),
      panelRef: ref,
      intent,
      navigate: (threadRef) =>
        void navigate({
          to: "/$environmentId/$threadId",
          params: buildThreadRouteParams(threadRef),
        }),
    });
  };

  const merge = async () => {
    if (!latestMergeBackRun || mergeTargetThreadId === null || busyAction !== null) return;
    if (mergeErrorToastId.current !== null) {
      toastManager.close(mergeErrorToastId.current);
      mergeErrorToastId.current = null;
    }
    setBusyAction("merge");
    const result = await mergeBack({
      environmentId: props.environmentId,
      input: {
        sourceThreadId: props.threadId,
        targetThreadId: mergeTargetThreadId,
        runId: latestMergeBackRun.id,
      },
    });
    setBusyAction(null);
    if (result._tag === "Failure") {
      mergeErrorToastId.current = toastManager.add({
        type: "error",
        title: gt`Could not merge back`,
      });
      return;
    }
    openThread(mergeTargetThreadId);
  };

  const detach = async () => {
    if (!canDetach || busyAction !== null) return;
    if (detachErrorToastId.current !== null) {
      toastManager.close(detachErrorToastId.current);
      detachErrorToastId.current = null;
    }
    setBusyAction("detach");
    const result = await stopSession({
      environmentId: props.environmentId,
      input: { threadId: props.threadId },
    });
    setBusyAction(null);
    if (result._tag === "Failure") {
      detachErrorToastId.current = toastManager.add({
        type: "error",
        title: gt`Could not disconnect agent session`,
      });
    }
  };

  const stopSubagent = async (
    childThreadId: ThreadId,
    agent: Pick<OrchestrationV2Subagent, "id" | "threadId">,
  ) => {
    if (stoppingId !== null) return;
    setStoppingId(childThreadId);
    const result = await interruptTurn({
      environmentId: props.environmentId,
      input: { threadId: agent.threadId, subagentId: agent.id },
    });
    setStoppingId(null);
    if (result._tag === "Failure") {
      toastManager.add({ type: "error", title: gt`Could not stop subagent` });
    }
  };

  const stopWorkflow = async (subagentId: string) => {
    if (stoppingId !== null) return;
    setStoppingId(subagentId);
    const result = await stopWorkflowCommand({
      environmentId: props.environmentId,
      input: { threadId: props.threadId, subagentId: NodeId.make(subagentId) },
    });
    setStoppingId(null);
    if (result._tag === "Failure") {
      toastManager.add({ type: "error", title: gt`Could not stop workflow` });
    }
  };

  const parentTitle =
    mergeTargetThreadId === null
      ? null
      : isHiddenRelation(mergeTargetThreadId)
        ? null
        : (graph.nodes.get(mergeTargetThreadId)?.thread?.title ?? null);

  const renderRelationshipRow = ({ threadId, edge }: ThreadRelationshipWalkRow) => {
    const node = graph.nodes.get(threadId);
    // The family read is fresher than an archived snapshot's copy of an omitted child.
    const childThread = childShell(threadId) ?? node?.thread ?? null;
    const isSubagent = edge.kind === "subagent";
    const isReportingRelationship = edge.kind === "report";
    const isReporter = isReportingRelationship && edge.sourceThreadId === props.threadId;
    const isMergeTarget = !isReportingRelationship && threadId === mergeTargetThreadId;
    const isParent = isParentThreadRelationship(edge, props.threadId);
    const relationStatus =
      (isParent && threadId === parentRef?.threadId
        ? (node?.thread?.activityRunStatus ?? parentNativeStatus)
        : undefined) ?? threadRelationshipRowStatus(graph, { threadId, edge });
    const rowStatus =
      isParent && relationStatus === "running" && node?.thread?.keepWarmStalled === true
        ? "stalled"
        : relationStatus;
    const stalled = rowStatus === "stalled";
    const limited = rowStatus === "limited";
    const ownWait = limited ? childWait(childThread) : null;
    const limitUntil =
      ownWait?.kind === "limit"
        ? ownWait.until
        : limited
          ? firstLimitUntil(nestedTree.rowsByChild.get(threadId))
          : null;
    const limitDetail =
      limitUntil === null
        ? undefined
        : gt`Usage limit · continues ${{ time: formatUpcomingTimestamp(limitUntil, timestampFormat, undefined, undefined, m) }}`;
    const notWorking = stalled || limited || rowStatus === "queued";
    const stalledChildren =
      nestedTree.rowsByChild
        .get(threadId)
        ?.filter((row) => row.depth === 1 && row.status === "stalled")
        .map((row) => subagentWaits.get(row.threadId)) ?? [];
    const wait = stalled ? relatedThreadWait(threadId, node?.thread, subagentWaits) : undefined;
    const statusLabel = stalled
      ? subagentWaitStatusLabel(wait, m)
      : threadRelationshipStatusLabel(rowStatus, m);
    const RelationshipIcon = isParent
      ? CornerLeftUpIcon
      : isSubagent || isReportingRelationship
        ? BotIcon
        : node?.thread?.lineage.sideChat === true
          ? MessagesSquareIcon
          : GitForkIcon;

    const projectedAgent = isSubagent && !isParent ? subagentsByThreadId.get(threadId) : undefined;
    const workflowGroup =
      projectedAgent === undefined ? undefined : workflowGroupsById.get(projectedAgent.id);
    const agent = workflowGroup
      ? projectedAgent
      : (reconcileProjectedSubagent(projectedAgent, childThread) ?? undefined);
    const failed = rowStatus === "failed" || rowStatus === "error";
    const reporterStartedAt = childThread?.activityRunStartedAt ?? childThread?.latestRunStartedAt;
    const elapsedAgent =
      agent ??
      (isReporter && rowStatus === "running" && reporterStartedAt != null
        ? { status: rowStatus, startedAt: DateTime.formatIso(reporterStartedAt), completedAt: null }
        : undefined);
    // A parked agent is idle but alive; it reads as waiting instead of its finished time.
    const parked = projectedAgent?.parked === true;
    const canStop =
      agent &&
      (agent.origin === "app_owned" ||
        (canStopNativeSubagent(agent) &&
          ["pending", "running", "waiting"].includes(agent.nativeStatus))) &&
      agent.startedAt &&
      ["pending", "running", "waiting"].includes(agent.status);
    const threadTitle = relationshipThreadTitle({
      title:
        workflowGroup?.workflow.workflowName ??
        // Fresher than an archived snapshot's copy.
        (Object.hasOwn(resolvedThreadTitles, threadId)
          ? resolvedThreadTitles[threadId]
          : undefined) ??
        childThread?.title ??
        agent?.title ??
        threadId,
      isSubagent,
    });
    const childSelection =
      agent?.origin === "app_owned" || isReportingRelationship
        ? childThread?.modelSelection
        : undefined;
    const providerInstanceId =
      childSelection?.instanceId ?? agent?.providerInstanceId ?? childThread?.providerInstanceId;
    const provider = providers?.find((entry) => entry.instanceId === providerInstanceId);
    const providerDriver = provider?.driver ?? agent?.driver;
    const canStopWorkflow =
      canOperateWorkflow &&
      workflowGroup?.workflow.status === "running" &&
      agent?.origin === "provider_native" &&
      providerDriver === "claudeAgent";
    const trailingVisibilityClass = (workflowGroup ? canStopWorkflow : canStop)
      ? "group-hover:opacity-0 group-focus-within:opacity-0 pointer-coarse:opacity-0 [@media(hover:none)]:opacity-0"
      : "";
    const project = projects.find((project) => project.id === childThread?.projectId);
    const isSideChat = node?.thread?.lineage.sideChat === true && !isParent;
    const hint = relationshipHint(edge, props.threadId, isSideChat, m);
    const openProps =
      isSideChat || (isSubagent && !isParent)
        ? trigger((intent) => openSideThreadRow(threadId, intent))
        : { onClick: () => openThread(threadId) };
    const RelationshipPopup = agent ? ThreadHoverCardPopup : TooltipPopup;
    const relationshipTooltip = agent ? (
      <LineageSubagentTooltip
        childRef={scopeThreadRef(props.environmentId, threadId)}
        title={threadTitle}
        model={agent.model}
        providerInstanceId={agent.providerInstanceId}
        origin={agent.origin}
        modelSelection={agent.modelSelection}
        providers={providers}
        driver={providerDriver}
        elapsed={
          limited || rowStatus === "queued" ? null : (
            <AgentElapsed environmentId={props.environmentId} agent={agent} />
          )
        }
        status={
          rowStatus === "running" || stalled
            ? "running"
            : rowStatus === "queued"
              ? "pending"
              : parked
                ? "waiting"
                : agent.status
        }
        stalled={stalled || limited}
        stalledLabel={stalled ? subagentWaitDetail(wait, m) : limitDetail}
        result={agent.result}
        progress={agent.progress}
        parentThread={currentThread ?? undefined}
        childThread={childThread ?? undefined}
        parentProject={currentProject}
        childProject={project}
      />
    ) : (
      <LineageTooltipContent title={threadTitle} hint={hint} />
    );
    const relationshipContent = (
      <>
        <ThreadRelationshipIcon
          driver={(isSubagent && !isParent) || isReportingRelationship ? providerDriver : undefined}
          provider={provider}
          providerEntries={providerEntries}
          fallbackIcon={RelationshipIcon}
          status={rowStatus}
        />
        <span className="min-w-0 flex-1">
          <span
            className="block truncate text-left text-sm font-medium leading-4 text-foreground/85"
            dir={textDirection(threadTitle)}
          >
            {threadTitle}
          </span>
        </span>
        {rowStatus === "running" && stalledChildren.length > 0 ? (
          <span className="shrink-0 text-2xs text-warning-foreground">
            {stalledRollupLabel(stalledChildren, m)}
          </span>
        ) : null}
        {agent || isReportingRelationship ? null : (
          <ArrowRightIcon className="size-3 shrink-0 text-muted-foreground opacity-0 transition-opacity group-hover:opacity-100" />
        )}
        {elapsedAgent &&
        !failed &&
        !notWorking &&
        !parked &&
        (deriveSubagentElapsedMs(elapsedAgent, 0) !== null || canStopWorkflow) ? (
          <span
            className={`shrink-0 text-2xs font-normal tabular-nums text-muted-foreground ${canStopWorkflow ? "min-w-6 text-end" : ""} ${trailingVisibilityClass}`}
          >
            <AgentElapsed environmentId={props.environmentId} agent={elapsedAgent} compact />
          </span>
        ) : !isMergeTarget ? (
          <span
            className={
              workflowGroup
                ? "sr-only"
                : `shrink-0 text-2xs ${failed ? "text-destructive" : stalled || limited ? "text-warning-foreground" : "text-muted-foreground"} ${trailingVisibilityClass}`
            }
          >
            {parked && !notWorking ? threadRelationshipStatusLabel("waiting", m) : statusLabel}
          </span>
        ) : null}
      </>
    );
    const relationshipLink = (
      <Tooltip>
        <TooltipTrigger
          delay={200}
          render={
            <ThreadDetailsControl
              size="sm"
              variant="ghost"
              part={workflowGroup ? "primary" : "row"}
              {...openProps}
            />
          }
        >
          {relationshipContent}
        </TooltipTrigger>
        <RelationshipPopup side="left">{relationshipTooltip}</RelationshipPopup>
      </Tooltip>
    );
    if (workflowGroup && agent) {
      return (
        <ThreadLineageWorkflowRow
          key={threadId}
          environmentId={props.environmentId}
          group={workflowGroup}
          providerInstanceId={agent.providerInstanceId}
          provider={provider}
          providers={providers}
          providerEntries={providerEntries}
          driver={providerDriver}
          onOpenThread={(memberThreadId, intent) =>
            openSideThreadRow(memberThreadId as ThreadId, intent)
          }
          onStop={canStopWorkflow ? () => void stopWorkflow(agent.id) : undefined}
          stopping={stoppingId === agent.id}
          stopDisabled={stoppingId !== null}
          header={relationshipLink}
        />
      );
    }
    return (
      <li key={threadId} className="group relative flex h-8 items-center rounded-lg">
        {isMergeTarget ? (
          <div className={THREAD_DETAILS_PANEL_SPLIT_GROUP_CLASS}>
            <Tooltip>
              <TooltipTrigger
                delay={200}
                render={
                  <ThreadDetailsControl
                    size="sm"
                    variant="ghost"
                    part="primary"
                    aria-label={`${threadTitle} ${statusLabel}`}
                    onClick={() => openThread(threadId)}
                  />
                }
              >
                {relationshipContent}
              </TooltipTrigger>
              <RelationshipPopup side="left">{relationshipTooltip}</RelationshipPopup>
            </Tooltip>
            <span aria-hidden="true" className={THREAD_DETAILS_PANEL_SPLIT_SEPARATOR_CLASS} />
            <SharedTooltipTrigger
              render={
                <ThreadDetailsControl
                  size="sm"
                  variant="ghost"
                  part="secondary"
                  aria-label={
                    parentTitle
                      ? gt`Merge back to ${{ parentTitle }}`
                      : gt`Merge back to source conversation`
                  }
                  aria-disabled={!canMerge || busyAction !== null || undefined}
                  onClick={() => void merge()}
                >
                  {busyAction === "merge" ? (
                    <Spinner size="xs" />
                  ) : (
                    <PullRequestGlyph.merged className="size-3" />
                  )}
                </ThreadDetailsControl>
              }
              label={
                latestMergeBackRun === null
                  ? gt`Complete a run in this fork before merging it back`
                  : parentTitle
                    ? gt`Merge this conversation back into ${{ parentTitle }}`
                    : gt`Merge this conversation back into its source`
              }
              side="left"
            />
            <span className="shrink-0 border border-transparent ps-1 pe-2.5 text-2xs font-medium text-muted-foreground">
              {statusLabel}
            </span>
          </div>
        ) : (
          relationshipLink
        )}
        {canStop && agent ? (
          <div className="pointer-events-none absolute right-1 top-1/2 -translate-y-1/2 opacity-0 group-hover:pointer-events-auto group-hover:opacity-100 group-focus-within:pointer-events-auto group-focus-within:opacity-100 pointer-coarse:pointer-events-auto pointer-coarse:opacity-100 [@media(hover:none)]:pointer-events-auto [@media(hover:none)]:opacity-100">
            <SharedTooltipTrigger
              render={
                <ThreadDetailsControl
                  size="icon-xs"
                  variant="ghost"
                  part="icon"
                  tone="destructive"
                  aria-label={gt`Stop subagent ${{ threadTitle }}`}
                  disabled={stoppingId !== null}
                  onClick={() => void stopSubagent(threadId, agent)}
                />
              }
              label={
                <>
                  <T>Stop subagent</T>
                </>
              }
              side="left"
            >
              {stoppingId === threadId ? (
                <Spinner aria-hidden size="xs" />
              ) : (
                <SquareIcon aria-hidden className="size-3 fill-current" />
              )}
            </SharedTooltipTrigger>
          </div>
        ) : null}
      </li>
    );
  };

  // Previous rows include archived children, which the Subagents panel leaves out.
  const hasSubagents =
    subagentsOpen || active.length > 0 || remoteActive.length > 0 || threadHasSubagents;
  const panelLabel = subagentsOpen ? gt`Close right panel` : gt`Open subagents in panel`;

  return (
    <TooltipProvider>
      {lineageVisible ? (
        <ThreadDetailsSection
          headingId="thread-details-lineage-heading"
          title={lineageHeading(
            gt({ context: "thread details section: parent and child agents" })`Lineage`,
            gt,
            { running: runningCount, nested: nestedTree.runningCount, stalled: stalledLabel },
          )}
          // A lone "Previous agents" row names itself; the heading returns for status or actions.
          showHeading={
            hasSubagents ||
            runningCount > 0 ||
            canDetach ||
            related.length > 0 ||
            reportsTo.length > 0 ||
            reporting.length > 0 ||
            active.length > 0 ||
            remoteActive.length > 0 ||
            delegatedFrom !== undefined
          }
          data-thread-relationships-panel
          actions={
            hasSubagents || canDetach ? (
              <div className="flex items-center gap-0.5">
                {hasSubagents ? (
                  <SharedTooltipTrigger
                    render={
                      <ThreadDetailsControl
                        size="icon-xs"
                        variant="ghost"
                        part="icon"
                        data-lineage-subagents
                        aria-label={panelLabel}
                        aria-expanded={subagentsOpen}
                        onClick={onToggleSubagents}
                      />
                    }
                    label={panelLabel}
                    side="left"
                  >
                    <PanelRightIcon className="size-3.5" />
                  </SharedTooltipTrigger>
                ) : null}
                {canDetach ? (
                  <Menu>
                    <MenuTrigger
                      render={
                        <ThreadDetailsControl
                          size="icon-xs"
                          variant="ghost"
                          part="icon"
                          aria-label={gt`More thread actions`}
                          disabled={busyAction !== null}
                        />
                      }
                    >
                      <MoreHorizontalIcon className="size-3.5" />
                    </MenuTrigger>
                    <MenuPopup align="end" className="min-w-60 max-w-(--available-width)">
                      <MenuItem onClick={() => void detach()}>
                        <UnplugIcon className="size-3.5" />
                        <T>Disconnect agent session</T>
                      </MenuItem>
                    </MenuPopup>
                  </Menu>
                ) : null}
              </div>
            ) : null
          }
        >
          {delegatedFrom === undefined ? null : (
            <ThreadLineageRowList hiddenCount={0} onShowMore={() => {}}>
              <DelegatedFromRow
                childRef={ref}
                delegatedFrom={delegatedFrom}
                fallbackLabel={currentThread?.linkOrigin?.label}
                anyInstanceBadge={hasInstanceBadge(providerEntries)}
              />
            </ThreadLineageRowList>
          )}
          {groups.map((group) => (
            <ThreadLineageGroup
              key={`${threadScopeKey}:${group.id}`}
              {...group}
              waitOf={rowWait}
              onExpandedChange={
                group.id === "previous"
                  ? (expanded) => setExpandedPreviousKey(expanded ? threadScopeKey : null)
                  : undefined
              }
            >
              {(visibleRows) =>
                visibleRows.map((row) =>
                  "remote" in row ? (
                    <RemoteSubagentRow
                      key={row.remote.id}
                      agent={row.remote}
                      parentRef={ref}
                      // Its provider instance belongs to the environment it runs in.
                      provider={providersByEnvironment
                        .get(row.remote.remoteChild.environmentId)
                        ?.find((entry) => entry.instanceId === row.remote.providerInstanceId)}
                      anyInstanceBadge={hasInstanceBadge(providerEntries)}
                    />
                  ) : row.edge.kind === "subagent" && row.edge.sourceThreadId === props.threadId ? (
                    <Fragment key={row.threadId}>
                      {renderRelationshipRow(row)}
                      <ThreadLineageNestedRows
                        environmentId={ref.environmentId}
                        rows={nestedTree.rowsByChild.get(row.threadId)}
                        providers={providers}
                        providerEntries={providerEntries}
                        onOpenThread={openThread}
                        waits={subagentWaits}
                      />
                    </Fragment>
                  ) : (
                    renderRelationshipRow(row)
                  ),
                )
              }
            </ThreadLineageGroup>
          ))}
        </ThreadDetailsSection>
      ) : null}
      {sideChatsVisible ? (
        <ThreadDetailsSection
          headingId="thread-details-side-chats-heading"
          title={lineageHeading(gt`Side chats`, gt, {
            running: runningSideChats,
            stalled: stalledSideChats,
          })}
          data-thread-side-chats-panel
        >
          <ThreadLineageGroup
            key={`${scopedThreadKey(ref)}:side-chats`}
            label={null}
            rows={sortRows(sideChats)}
            expanded
            waitOf={rowWait}
          >
            {(visibleRows) => visibleRows.map(renderRelationshipRow)}
          </ThreadLineageGroup>
        </ThreadDetailsSection>
      ) : null}
    </TooltipProvider>
  );
});
