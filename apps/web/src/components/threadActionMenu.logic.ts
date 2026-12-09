import {
  pacedChoiceOf,
  pacedFromChoice,
  type CodexFunding,
  type CodexQuotaWait,
  type ContextMenuItem,
  type OrchestratorMcpPacedChoice,
  type ThreadGroup,
  type ThreadPaced,
} from "@t3tools/contracts";
import type { SnoozePreset } from "@t3tools/client-runtime/state/thread-settled";
import type { UsageResetSnoozeOption } from "@t3tools/client-runtime/usage-reset-snooze";
import { codexDefaultFundingLabel } from "@t3tools/shared/usageLimitsCopy";
import { msg } from "gt-react";

import { m, type MessageResolver } from "../i18n/messages";

export type ThreadActionMenuId =
  | "find"
  | "new-thread-on-branch"
  | "filter-by-project"
  | "turn-into-project"
  | "project-settings"
  | "pin"
  | "unpin"
  | "settle"
  | "unsettle"
  | "auto-settle"
  | "auto-settle:enabled"
  | "auto-settle:always"
  | "auto-settle:disabled"
  | "compact-before-expiry"
  | "compact-before-expiry:default"
  | "compact-before-expiry:once"
  | "compact-before-expiry:on"
  | "compact-before-expiry:off"
  | "plan-usage-only"
  | "codex-funding"
  | "codex-funding:inherit"
  | "codex-funding:plan-only"
  | "codex-funding:allow-credits"
  | "codex-quota-wait"
  | "codex-quota-wait:default"
  | "codex-quota-wait:until-reset"
  | "codex-quota-wait:return-error"
  | "paced"
  | "paced:off"
  | "paced:5h"
  | "paced:7d"
  | "paced:both"
  | "router-coordinator"
  | "report-top-level"
  | "snooze"
  | `snooze:${string}`
  | "unsnooze"
  | GroupMenuId
  | "rename"
  | "context-note"
  | "regenerate-title"
  | "mark-unread"
  | "share-guest"
  | "move-workspace"
  | "continue-elsewhere"
  | "copy"
  | "copy-path"
  | "copy-branch"
  | "copy-thread"
  | "copy-thread-id"
  | "archive"
  | "delete";

/** `group` opens the dialog. `group:<id>` joins that group. `groups` is the submenu itself. */
export type GroupMenuId = "groups" | "group" | `group:${string}` | "ungroup";

export type DraftActionMenuId =
  | "copy"
  | "copy-path"
  | "copy-branch"
  | "project-settings"
  | "discard";

export function buildDraftActionMenuItems(
  options: {
    readonly hasPath: boolean;
    readonly hasBranch: boolean;
    readonly hasProject: boolean;
  },
  resolve: MessageResolver = m,
): ReadonlyArray<ContextMenuItem<DraftActionMenuId>> {
  return [
    {
      id: "copy",
      label: resolve(msg({ context: "submenu of things to copy" })`Copy`),
      icon: "copy",
      disabled: !options.hasPath && !options.hasBranch,
      children: [
        ...(options.hasPath
          ? [
              {
                id: "copy-path" as const,
                label: resolve(msg({ context: "copy the file path" })`Path`),
                icon: "folder",
              },
            ]
          : []),
        ...(options.hasBranch
          ? [
              {
                id: "copy-branch" as const,
                label: resolve(msg({ context: "copy the git branch name" })`Branch`),
                icon: "git-branch",
              },
            ]
          : []),
      ],
    },
    ...(options.hasProject
      ? [
          {
            id: "project-settings" as const,
            label: resolve(msg("Project settings")),
            icon: "settings",
          },
        ]
      : []),
    {
      id: "discard",
      label: resolve(msg("Discard draft")),
      icon: "trash",
      destructive: true,
      separatorBefore: true,
    },
  ];
}

export interface ThreadActionMenuState {
  readonly canOperate: boolean;
  /** Settle, snooze and their undo stay available until the host denies the operate scope. */
  readonly canTriage?: boolean;
  readonly canFind?: boolean;
  /** False where no inline title editor is rendered, such as sidebar search results. */
  readonly canRename?: boolean;
  readonly grouped?: boolean;
  /** The groups this thread can join. */
  readonly groups?: ReadonlyArray<ThreadGroup>;
  readonly branch: string | null;
  readonly projectFilter: {
    readonly label: string;
    readonly isActive: boolean;
  } | null;
  readonly isPinned: boolean;
  readonly isSettled: boolean;
  readonly autoSettleEnabled: boolean;
  /** Undefined when the server has no per-thread When done. */
  readonly autoSettleAlways?: boolean | undefined;
  /** Undefined when the server has no per-thread idle compaction. */
  readonly compactBeforeCacheExpires?: boolean | null | undefined;
  /** Undefined when the server has no one-shot compaction mark. */
  readonly compactOnce?: boolean | undefined;
  /** Undefined when the server does not support paced threads. */
  readonly paced?: ThreadPaced | null | undefined;
  /** Fork: undefined where the quota router's Coordinator mark does nothing; see coordinatorForMenu. */
  readonly routerCoordinator?: boolean | undefined;
  /** Fork: the router applies no tiers to Codex, so there the mark only drops worker limits. */
  readonly routerCoordinatorCodex?: boolean | undefined;
  readonly planUsageOnly?: boolean | undefined;
  /** Fork: whether reporting threads show at the top level; undefined when nothing reports here. */
  readonly reportTopLevel?: boolean | undefined;
  readonly codexFunding?: CodexFunding | undefined;
  readonly codexDefaultPlanOnly?: boolean | undefined;
  readonly codexQuotaWait?: CodexQuotaWait | undefined;
  readonly isSnoozed: boolean;
  readonly canSnoozeNow: boolean;
  readonly isRegeneratingTitle: boolean;
  /** Archive rejects attached providers, so disable it while running. */
  readonly isRunning: boolean;
  /** The server marks unread against the latest run's completion, so in-flight runs cannot be. */
  readonly hasCompletedRun: boolean;
  readonly supports: {
    readonly settlement: boolean;
    readonly autoSettleOptOut: boolean;
    readonly snooze: boolean;
    readonly pinning: boolean;
    readonly titleRegeneration: boolean;
  };
  readonly snoozePresets: ReadonlyArray<SnoozePreset>;
  readonly usageResetSnoozeOptions: ReadonlyArray<UsageResetSnoozeOption>;
  /** Guest links need their own grant, so the caller checks it instead of `canOperate`. */
  readonly canShareWithGuest?: boolean;
  /** The thread's machine offers links, this client may move threads, and no move is under way. */
  readonly canContinueElsewhere?: boolean;
  readonly canMoveWorkspace?: boolean;
  /** A No project thread with its own folder, on a server that can promote it. */
  readonly canTurnIntoProject?: boolean;
}

export function codexThreadPolicyAction(
  action: Extract<ThreadActionMenuId, `codex-funding:${string}` | `codex-quota-wait:${string}`>,
) {
  switch (action) {
    case "codex-funding:inherit":
      return { codexFunding: "inherit" } as const;
    case "codex-funding:plan-only":
      return { codexFunding: "plan-only" } as const;
    case "codex-funding:allow-credits":
      return { codexFunding: "allow-credits" } as const;
    case "codex-quota-wait:default":
      return { codexQuotaWait: "default" } as const;
    case "codex-quota-wait:until-reset":
      return { codexQuotaWait: "until-reset" } as const;
    case "codex-quota-wait:return-error":
      return { codexQuotaWait: "return-error" } as const;
  }
}

/** Local navigation, read markers, and copying remain available to read-only clients. */
export function threadActionRequiresOperate(action: ThreadActionMenuId): boolean {
  return ![
    "find",
    "new-thread-on-branch",
    "project-settings",
    "mark-unread",
    "share-guest",
    "copy",
    "copy-path",
    "copy-branch",
    "copy-thread",
    "copy-thread-id",
  ].includes(action);
}

/**
 * The server marks unread against the latest run's completion, and a stopped run never reads as
 * unread, so only a run that finished on its own can be marked unread.
 */
export function canMarkLatestRunUnread(
  run: { readonly status: string; readonly completedAt?: string | null } | null | undefined,
): boolean {
  return run?.completedAt != null && run.status !== "interrupted" && run.status !== "cancelled";
}

export function isThreadTriageAction(action: string): boolean {
  return (
    action === "settle" ||
    action === "unsettle" ||
    action === "snooze" ||
    action === "unsnooze" ||
    action.startsWith("snooze:")
  );
}

/** Lists the groups to join. With none to join, the entry opens the dialog for a new group. */
export function buildGroupMenuItems(
  state: {
    readonly grouped: boolean;
    readonly groups: ReadonlyArray<ThreadGroup>;
    readonly disabled?: boolean;
  },
  resolve: MessageResolver = m,
): ReadonlyArray<ContextMenuItem<GroupMenuId>> {
  const { grouped, groups } = state;
  const lock = state.disabled ? { disabled: true } : {};
  return [
    groups.length === 0
      ? {
          id: "group",
          label: grouped ? resolve(msg("Move to group…")) : resolve(msg("Add to group…")),
          icon: "list-tree",
          ...lock,
        }
      : {
          id: "groups",
          label: grouped ? resolve(msg("Move to group")) : resolve(msg("Add to group")),
          icon: "list-tree",
          ...lock,
          children: [
            ...groups.map((group) => ({
              id: `group:${group.id}` as const,
              label: group.name,
              ...lock,
            })),
            { id: "group", label: resolve(msg("New group…")), separatorBefore: true, ...lock },
          ],
        },
    ...(grouped
      ? [
          {
            id: "ungroup" as const,
            label: resolve(msg("Remove from group")),
            icon: "ungroup",
            ...lock,
          },
        ]
      : []),
  ];
}

export function buildThreadActionMenuItems(
  state: ThreadActionMenuState,
  resolve: MessageResolver = m,
): ReadonlyArray<ContextMenuItem<ThreadActionMenuId>> {
  const items: ReadonlyArray<ContextMenuItem<ThreadActionMenuId>> = [
    ...(state.canFind
      ? [{ id: "find" as const, label: resolve(msg("Find in thread")), icon: "text-search" }]
      : []),
    ...(state.branch
      ? [
          {
            id: "new-thread-on-branch" as const,
            label: resolve(msg`New thread on ${{ branch: state.branch }}`),
            icon: "message-square-plus",
          },
        ]
      : []),
    ...(state.supports.pinning
      ? [
          state.isPinned
            ? { id: "unpin" as const, label: resolve(msg("Unpin thread")), icon: "pin-off" }
            : { id: "pin" as const, label: resolve(msg("Pin thread")), icon: "pin" },
        ]
      : []),
    ...(state.supports.settlement
      ? [
          state.isSettled
            ? {
                id: "unsettle" as const,
                label: resolve(msg("Un-settle thread")),
                icon: "circle-check",
              }
            : { id: "settle" as const, label: resolve(msg("Settle thread")), icon: "circle-check" },
        ]
      : []),
    ...(state.supports.snooze
      ? [
          state.isSnoozed
            ? { id: "unsnooze" as const, label: resolve(msg("Wake now")), icon: "clock" }
            : {
                id: "snooze" as const,
                label: resolve(msg({ context: "verb, snooze the thread" })`Snooze`),
                icon: "clock",
                disabled: !state.canSnoozeNow,
                children: [
                  ...state.snoozePresets.map((preset) => ({
                    id: `snooze:${preset.id}` as const,
                    label: preset.label,
                    detail: preset.whenLabel,
                  })),
                  ...state.usageResetSnoozeOptions.map((option, index) => ({
                    id: option.id,
                    label: option.label,
                    separatorBefore: index === 0 && state.snoozePresets.length > 0,
                  })),
                  {
                    id: "snooze:custom" as const,
                    label: resolve(msg("Custom…")),
                    separatorBefore:
                      state.snoozePresets.length > 0 && state.usageResetSnoozeOptions.length === 0,
                  },
                ],
              },
        ]
      : []),
    ...(state.grouped !== undefined
      ? buildGroupMenuItems({ grouped: state.grouped, groups: state.groups ?? [] }, resolve)
      : []),
    {
      id: "rename",
      label: resolve(msg("Rename thread")),
      icon: "pencil",
      disabled: state.canRename === false,
      separatorBefore: true,
    },
    { id: "context-note", label: resolve(msg("Context note…")), icon: "pencil" },
    ...(state.supports.titleRegeneration
      ? [
          {
            id: "regenerate-title" as const,
            label: state.isRegeneratingTitle
              ? resolve(msg("Regenerating…"))
              : resolve(msg("Regenerate title")),
            icon: "refresh-cw",
            disabled: state.isRegeneratingTitle,
          },
        ]
      : []),
    ...(state.hasCompletedRun && !state.isRunning
      ? [{ id: "mark-unread" as const, label: resolve(msg("Mark unread")), icon: "mail-open" }]
      : []),
    ...(state.canShareWithGuest
      ? [{ id: "share-guest" as const, label: resolve(msg("Share with guest")), icon: "user-plus" }]
      : []),
    ...(state.canMoveWorkspace
      ? [
          {
            id: "move-workspace" as const,
            label: resolve(msg("Move to project…")),
            icon: "folder",
            disabled: state.isRunning,
          },
        ]
      : []),
    ...(state.canContinueElsewhere
      ? [
          {
            id: "continue-elsewhere" as const,
            label: resolve(msg("Continue on another machine…")),
            icon: "monitor-up",
            // A move waits for nothing: the server refuses one while a turn runs.
            disabled: state.isRunning,
          },
        ]
      : []),
    ...(state.projectFilter
      ? [
          {
            id: "filter-by-project" as const,
            label: state.projectFilter.isActive
              ? resolve(msg("Show all projects"))
              : resolve(msg`Filter by ${{ project: state.projectFilter.label }}`),
            icon: "folder-tree",
          },
        ]
      : []),
    ...(state.canTurnIntoProject
      ? [
          {
            id: "turn-into-project" as const,
            label: resolve(msg("Turn into project")),
            icon: "folder-plus",
            disabled: state.isRunning,
          },
        ]
      : []),
    ...(state.supports.autoSettleOptOut
      ? [
          {
            id: "auto-settle" as const,
            label: resolve(msg("Auto-settle behavior")),
            icon: "timer",
            children: [
              {
                id: "auto-settle:enabled" as const,
                label: resolve(msg("Follow settings")),
                checked: state.autoSettleEnabled && state.autoSettleAlways !== true,
              },
              ...(state.autoSettleAlways === undefined
                ? []
                : [
                    {
                      id: "auto-settle:always" as const,
                      label: resolve(msg("When done")),
                      checked: state.autoSettleAlways,
                    },
                  ]),
              {
                id: "auto-settle:disabled" as const,
                label: resolve(msg({ context: "auto-settle never" })`Never`),
                checked: !state.autoSettleEnabled,
              },
            ],
          },
        ]
      : []),
    ...(state.compactBeforeCacheExpires !== undefined
      ? [
          {
            id: "compact-before-expiry" as const,
            label: resolve(msg("Compact before cache expires")),
            icon: "timer",
            children: [
              {
                id: "compact-before-expiry:default" as const,
                label: resolve(msg("Follow settings")),
                checked: state.compactBeforeCacheExpires === null && state.compactOnce !== true,
              },
              // The server refuses a one-shot mark on a thread set to Never.
              ...(state.compactOnce === undefined || state.compactBeforeCacheExpires === false
                ? []
                : [
                    {
                      id: "compact-before-expiry:once" as const,
                      label: resolve(msg("This time only")),
                      checked: state.compactOnce,
                    },
                  ]),
              {
                id: "compact-before-expiry:on" as const,
                label: resolve(msg("Always")),
                checked: state.compactBeforeCacheExpires === true && state.compactOnce !== true,
              },
              {
                id: "compact-before-expiry:off" as const,
                label: resolve(msg("Never")),
                checked: state.compactBeforeCacheExpires === false,
              },
            ],
          },
        ]
      : []),
    ...(state.planUsageOnly === undefined
      ? []
      : [
          {
            id: "plan-usage-only" as const,
            label: resolve(msg("Plan usage only")),
            checked: state.planUsageOnly,
          },
        ]),
    ...(state.codexFunding === undefined
      ? []
      : [
          {
            id: "codex-funding" as const,
            label: resolve(msg("Codex funding")),
            children: (
              [
                ["inherit", codexDefaultFundingLabel(state.codexDefaultPlanOnly ?? true, resolve)],
                ["plan-only", resolve(msg("Subscription quota only"))],
                ["allow-credits", resolve(msg("Allow paid credits for this thread"))],
              ] as const
            ).map(([choice, label]) => ({
              id: `codex-funding:${choice}` as const,
              checked: choice === state.codexFunding,
              label,
            })),
          },
          {
            id: "codex-quota-wait" as const,
            label: resolve(msg("When Codex quota runs out")),
            children: (
              [
                ["default", msg("Wait if reset is within an hour")],
                ["until-reset", msg("Wait until reset")],
                ["return-error", msg("Return usage limit error")],
              ] as const
            ).map(([choice, label]) => ({
              id: `codex-quota-wait:${choice}` as const,
              checked: choice === state.codexQuotaWait,
              label: resolve(label),
            })),
          },
        ]),
    ...(state.paced !== undefined
      ? [
          {
            id: "paced" as const,
            label: resolve(msg({ context: "submenu for pacing a thread to usage windows" })`Paced`),
            icon: "timer",
            children: (
              [
                ["off", msg({ context: "pacing disabled" })`Off`],
                ["5h", msg("5-hour window")],
                ["7d", msg("Weekly window")],
                ["both", msg({ context: "both 5-hour and weekly usage windows" })`Both`],
              ] as const
            ).map(([choice, label]) => ({
              id: `paced:${choice}` as const,
              label: resolve(label),
              checked: pacedChoiceOf(state.paced) === choice,
            })),
          },
        ]
      : []),
    ...(state.routerCoordinator === undefined
      ? []
      : [
          {
            id: "router-coordinator" as const,
            label: resolve(
              msg({
                context: "marks the thread as a coordinator of other agents for the quota router",
              })`Coordinator`,
            ),
            detail: resolve(
              state.routerCoordinatorCodex === true
                ? msg("No worker limits")
                : msg({ context: "quota router tier" })`Router priority`,
            ),
            checked: state.routerCoordinator,
          },
        ]),
    ...(state.reportTopLevel === undefined
      ? []
      : [
          {
            id: "report-top-level" as const,
            label: resolve(msg("Show reporting threads at top level")),
            checked: state.reportTopLevel,
          },
        ]),
    {
      id: "copy",
      label: resolve(msg({ context: "submenu of things to copy" })`Copy`),
      icon: "copy",
      separatorBefore: true,
      children: [
        {
          id: "copy-path",
          label: resolve(msg({ context: "copy the file path" })`Path`),
          icon: "folder",
        },
        ...(state.branch
          ? [
              {
                id: "copy-branch" as const,
                label: resolve(msg({ context: "copy the git branch name" })`Branch`),
                icon: "git-branch",
              },
            ]
          : []),
        {
          id: "copy-thread",
          label: resolve(msg({ context: "copy the thread contents" })`Thread`),
          icon: "message-square",
        },
        { id: "copy-thread-id", label: resolve(msg("Thread ID")), icon: "hash" },
      ],
    },
    { id: "project-settings", label: resolve(msg("Project settings")), icon: "settings" },
    {
      id: "archive",
      label: resolve(msg("Archive thread")),
      icon: "archive",
      disabled: state.isRunning,
      separatorBefore: true,
    },
    {
      id: "delete",
      label: resolve(msg({ context: "verb, delete the thread" })`Delete`),
      destructive: true,
      icon: "trash",
    },
  ];
  return state.canOperate
    ? items
    : items.map((item) =>
        threadActionRequiresOperate(item.id) &&
        !(state.canTriage === true && isThreadTriageAction(item.id))
          ? {
              ...item,
              disabled: true,
              ...(item.children
                ? { children: item.children.map((child) => ({ ...child, disabled: true })) }
                : {}),
            }
          : item,
      );
}

export function compactBeforeCacheExpiresChoice(
  action:
    | "compact-before-expiry:default"
    | "compact-before-expiry:once"
    | "compact-before-expiry:on"
    | "compact-before-expiry:off",
): boolean | null | "once" {
  if (action === "compact-before-expiry:default") return null;
  if (action === "compact-before-expiry:once") return "once";
  return action === "compact-before-expiry:on";
}

export function pacedChoiceAction(
  action: `paced:${OrchestratorMcpPacedChoice}`,
): ThreadPaced | null {
  return pacedFromChoice(action.slice("paced:".length) as OrchestratorMcpPacedChoice);
}
