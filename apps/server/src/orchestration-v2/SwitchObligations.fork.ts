import type { ThreadId } from "@t3tools/contracts/baseSchemas";
import {
  ORCHESTRATION_V2_HANDOFF_BLOCKING_RUN_STATUSES,
  isOrchestrationV2WorkActive,
} from "@t3tools/contracts/orchestrationV2";
import { DEFAULT_THREAD_REPORT_ON } from "@t3tools/contracts/threadReportTo.fork";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
// oxlint-disable-next-line effecttsgo/node-builtin-import -- same opaque references as SwitchInventory.
import * as NodeCrypto from "node:crypto";
import { switchScope } from "./SwitchProof.fork.ts";
import { peerReportEffectPrefix } from "./EffectOutbox.ts";
import type { EventSinkV2Shape } from "./EventSink.ts";
import type { ProjectionStoreV2Shape } from "./ProjectionStore.ts";
import { isPassiveInboxRun, queuedRunsInDeliveryOrder } from "./QueuedRunOrder.ts";
import {
  REPORT_TO_DELIVERY_FAILURE_ITEM_PREFIX,
  REPORT_TO_NOTICE_MESSAGE_PREFIX,
} from "./ReportToDeliveryFailure.fork.ts";

// Only the already authorized local projection. ThreadManagementService.getThreadRecords
// may import a legacy transcript. These reads must never create or repair history.
export type WorkReads = Pick<
  ProjectionStoreV2Shape,
  "getThreadRecords" | "getMessagesById" | "getThreadShell" | "getPendingReportToRuns"
>;
const ref = (id: string) => NodeCrypto.createHash("sha256").update(id).digest("hex");
const encode = Schema.encodeSync(Schema.fromJsonString(Schema.Unknown));
const optional = <A, E>(read: Effect.Effect<A, E>) =>
  read.pipe(Effect.orElseSucceed(() => undefined));

// Also usable when the event log is incomplete. Re-read the
// projections even if the source sequence did not move (e.g. report delivery).
export const openObligations = Effect.fnUntraced(function* (
  sink: Pick<EventSinkV2Shape, "latestSequence">,
  store: WorkReads,
  threadId: ThreadId,
  through: number | undefined,
) {
  const namespace = (yield* switchScope)?.(threadId);
  if (!namespace) return yield* Effect.fail("inventory-content-disabled");
  const capture = Effect.gen(function* () {
    const gaps = new Set(["future-schedules-unavailable", "incoming-reports-unavailable"]);
    const versions: string[] = [];
    const current = () => optional(sink.latestSequence({ threadId }));
    if (through === undefined || (yield* current()) !== through) gaps.add("stale-history");
    const shell = yield* optional(store.getThreadShell(threadId));
    const local = shell?.id === threadId && shell.archivedAt === null ? shell : undefined;
    if (!local?.pendingBackgroundTasks) gaps.add("background-unavailable");
    const records = yield* optional(
      store.getThreadRecords(
        threadId,
        ["runs", "subagents", "runtimeRequests", "providerThreads", "turnItems"],
        {
          providerThreadsWithPendingBackgroundTasksOnly: true,
          turnItemTypes: [
            "command_execution",
            "dynamic_tool",
            "link_request",
            "approval_request",
            "user_input_request",
            "user_message",
            "handoff_request",
          ],
          turnItemStatuses: ["pending", "running", "waiting"],
          runStatuses: ORCHESTRATION_V2_HANDOFF_BLOCKING_RUN_STATUSES,
          runtimeRequestStatuses: ["pending"],
          omitSettledSubagents: true,
        },
      ),
    );
    const valid =
      records?.thread.id === threadId &&
      records.thread.deletedAt === null &&
      records.thread.archivedAt === null
        ? records
        : undefined;
    if (!valid) gaps.add("thread-records-unavailable");
    // Shell summaries intentionally hide jobs during an active run. Consult
    // pending provider rows as well, without traversing child histories.
    const tasks = new Map((local?.pendingBackgroundTasks ?? []).map((task) => [task.taskId, task]));
    if (tasks.size !== local?.pendingBackgroundTasks?.length && local?.pendingBackgroundTasks)
      gaps.add("ambiguous-background-work");
    for (const provider of valid?.providerThreads ?? []) {
      if (provider.appThreadId !== threadId) {
        gaps.add("foreign-provider");
        continue;
      }
      for (const task of provider.pendingBackgroundTasks ?? []) {
        const existing = tasks.get(task.taskId);
        if (
          existing &&
          (existing.kind !== task.kind ||
            existing.runId !== task.runId ||
            existing.itemId !== task.itemId ||
            existing.awaited !== task.awaited ||
            existing.sourceThreadId !== task.sourceThreadId)
        )
          gaps.add("ambiguous-background-work");
        else tasks.set(task.taskId, task);
      }
    }
    const jobs = [...tasks.values()].flatMap((task) => {
      if (task.sourceThreadId !== undefined && task.sourceThreadId !== threadId) {
        gaps.add("foreign-background-work");
        return [];
      }
      return [
        {
          id: ref(task.taskId),
          kind: task.kind,
          run: task.runId && ref(task.runId),
          item: task.itemId && ref(task.itemId),
          awaited: task.awaited === true,
          needsUserAction: task.needsUserAction === true,
        },
      ];
    });
    const liveItems = valid?.turnItems.flatMap((item) => {
      if (item.threadId !== threadId) {
        gaps.add("foreign-item");
        return [];
      }
      return [
        {
          id: ref(item.id),
          run: item.runId && ref(item.runId),
          kind: item.type,
          status: item.status,
          updated: DateTime.formatIso(item.updatedAt),
        },
      ];
    });
    const children = valid?.subagents.flatMap((task) => {
      if (task.threadId !== threadId) {
        gaps.add("foreign-child");
        return [];
      }
      if (task.remoteChild) gaps.add("remote-child-unverified");
      if (task.resultOmitted) gaps.add("child-result-omitted");
      if (task.result != null) versions.push(ref(task.result));
      return [
        {
          id: ref(task.id),
          run: task.runId && ref(task.runId),
          child: task.childThreadId && ref(task.childThreadId),
          origin: task.origin,
          active: isOrchestrationV2WorkActive(task.status),
          status: task.status,
          delivery: task.completionDelivery?.state,
          result: task.resultOmitted ? "omitted" : task.result == null ? "absent" : "restricted",
          updated: DateTime.formatIso(task.updatedAt),
          jobs: task.backgroundWork?.map((job) => ({ kind: job.kind, awaited: !!job.awaited })),
        },
      ];
    });
    const approvals = valid?.runtimeRequests.map((request) => ({
      id: ref(request.id),
      node: ref(request.nodeId),
      status: request.status,
      action: request.kind === "user_input" ? "await-answer" : "await-authorization",
      created: DateTime.formatIso(request.createdAt),
    }));
    const card = local?.pendingRuntimeRequest;
    if (card && !approvals?.some((request) => request.id === ref(card.id)))
      gaps.add("unmatched-request");
    if (local?.pendingGuestMessageCount) gaps.add("guest-messages-unread");

    const runs = valid?.runs.filter((run) => {
      if (run.threadId !== threadId) gaps.add("foreign-run");
      return run.threadId === threadId;
    });
    const messages =
      runs &&
      (yield* optional(
        store.getMessagesById(
          threadId,
          runs.map((run) => run.userMessageId),
        ),
      ));
    const inputs = runs?.flatMap((run) => {
      const message = messages?.get(run.userMessageId);
      if (
        !message ||
        message.threadId !== threadId ||
        message.runId !== run.id ||
        message.id !== run.userMessageId ||
        message.role !== "user" ||
        message.workflowScript
      ) {
        gaps.add("missing-or-ambiguous-input");
        return [];
      }
      versions.push(ref(message.text));
      return [message];
    });
    const ordered =
      runs && inputs && inputs.length === runs.length
        ? [
            ...queuedRunsInDeliveryOrder({ runs, messages: inputs }),
            ...runs.filter((run) => run.status !== "queued" || isPassiveInboxRun(run)),
          ]
        : runs;
    const byId = new Map(inputs?.map((message) => [message.id, message]));
    const work = ordered?.map((run) => {
      const message = byId.get(run.userMessageId);
      return {
        id: ref(run.id),
        message: ref(run.userMessageId),
        status: run.status,
        position: run.queuePosition,
        inbox: isPassiveInboxRun(run),
        steer: run.deliveryIntent === "steer" || !!run.steerWhenReadyRunId,
        startsNext: !!run.startsNext,
        explicitQueue: !!run.explicitQueue,
        delivery: run.deliveryUncertain || run.boundaryOffer ? "verify-before-retry" : "preserve",
        held: !!run.queueHeld,
        outage: !!run.outageHeld,
        start: !!run.startHeld,
        usage: !!run.codexUsageHold,
        background: !!run.waitsForBackgroundWork,
        uncertain: !!run.deliveryUncertain,
        boundary: !!run.boundaryOffer,
        schedule: message?.scheduledTaskId && ref(message.scheduledTaskId),
        updated: message && DateTime.formatIso(message.updatedAt),
        attachments: message?.attachments.map((file) => ref(file.id)),
      };
    });

    // Reuse notice recovery's bound query. A receipt or an outbox row alone
    // cannot establish delivery. Never follow the binding to another history.
    const owner = valid?.thread.reportTo;
    const report = owner && {
      id: ref(owner.threadId),
      environment: owner.environmentId && ref(owner.environmentId),
      on: owner.on,
      boundAt: owner.boundAt,
    };
    const pendingReports: string[] = [];
    if (owner && owner.on !== "never") {
      gaps.add("report-delivery-unverified");
      if (owner.boundAt && (owner.on === "turn" || owner.on === DEFAULT_THREAD_REPORT_ON)) {
        const pending = yield* optional(
          store.getPendingReportToRuns({
            reporterId: threadId,
            ...(owner.environmentId === undefined
              ? { ownerId: owner.threadId }
              : { peerEffectPrefix: peerReportEffectPrefix(owner, "send") }),
            boundAt: owner.boundAt,
            messagePrefix: `${REPORT_TO_NOTICE_MESSAGE_PREFIX}${encodeURIComponent(threadId)}:`,
            issuePrefix: REPORT_TO_DELIVERY_FAILURE_ITEM_PREFIX,
            afterOrdinal: 0,
          }),
        );
        // Recovery pages contain at most 32 runs. Bound this private read to one page.
        if (!pending || pending.length >= 32) gaps.add("pending-reports-partial");
        for (const run of pending ?? []) {
          if (run.threadId === threadId) pendingReports.push(ref(run.id));
          else gaps.add("foreign-report");
        }
      } else gaps.add("pending-reports-unavailable");
    }
    if (through === undefined || (yield* current()) !== through) gaps.add("stale-history");
    const snapshot = {
      thread: ref(threadId),
      through,
      jobs,
      liveItems,
      children,
      approvals,
      work,
      report,
      pendingReports,
      createdBySchedule: valid?.thread.scheduledTaskId && ref(valid.thread.scheduledTaskId),
      // Observations can restrict an action. They can never grant funding,
      // transfer ownership, clear Stop or establish that a purchase failed.
      safeguards: {
        stopRequested: local?.latestRunStopRequested,
        planOnly: local?.planUsageOnly || valid?.thread.planUsageOnly,
        funding: valid?.thread.codexFunding,
        usageHold: local && !!local.codexUsageHold,
        startHold: local && !!local.startHeld,
        spending: "recheck-authorization",
        irreversibleEffects: "verify-before-retry",
        queue: "preserve-holds",
      },
      card: card && ref(card.id),
      guests: local?.pendingGuestMessageCount,
      inbox: local?.agentInbox?.count,
      // ScheduledTaskService.list reads all projects. A scheduled message
      // proves only that dispatch, never the current schedule or its next run.
      schedules: "unavailable",
      incomingReports: "unavailable",
      gaps: [...gaps],
      coverage: "partial",
    };
    // A matching running attachment advances the cursor without changing work.
    // The supervised writer validates that delta independently at submission.
    const workRevision = ref(encode([namespace, { ...snapshot, through: null }, versions]));
    return { snapshot, revision: ref(encode([through, workRevision])), workRevision };
  });
  const { snapshot, revision, workRevision } = yield* capture;
  const reconcile = Effect.gen(function* () {
    const next = yield* capture;
    return {
      status: next.revision !== revision ? "changed" : "no-observed-change",
      current: next.snapshot,
    };
  });
  return { snapshot, reconcile, workRevision };
});
