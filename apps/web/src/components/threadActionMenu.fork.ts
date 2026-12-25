import type { ContextMenuItem } from "@t3tools/contracts/ipc";
import type { EnvironmentThreadShell } from "@t3tools/client-runtime/state/models";
import { reportFoldMenuState } from "@t3tools/client-runtime/state/report-folders";
import { codexDefaultFundingLabel } from "@t3tools/shared/usageLimitsCopy";
import { msg } from "gt-react";

import type { MessageResolver } from "../i18n/messages";
import type { ThreadActionMenuId, ThreadActionMenuState } from "./threadActionMenu.logic";

/** The fork's per-thread settings, shared by the thread header menu and the sidebar row menu. */
export type ForkThreadSettingsMenuState = Pick<
  ThreadActionMenuState,
  | "autoSettleAlways"
  | "compactBeforeCacheExpires"
  | "compactOnce"
  | "planUsageOnly"
  | "codexFunding"
  | "codexDefaultPlanOnly"
  | "codexQuotaWait"
  | "routerCoordinator"
  | "routerCoordinatorCodex"
  | "reportTopLevel"
> & {
  /** Undefined where the server has no per-thread auto-settle opt-out. */
  readonly autoSettleEnabled?: boolean | undefined;
};

/** Each entry shows only where the thread's server and provider support it. */
export function buildForkThreadSettingsMenuItems(
  state: ForkThreadSettingsMenuState,
  resolve: MessageResolver,
): ReadonlyArray<ContextMenuItem<ThreadActionMenuId>> {
  return [
    ...(state.autoSettleEnabled === undefined
      ? []
      : [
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
        ]),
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
    ...(state.routerCoordinator === undefined
      ? []
      : [
          {
            id: "router-coordinator" as const,
            label: resolve(
              msg({ context: "this thread goes before others when usage is short" })`Priority`,
            ),
            detail: resolve(
              state.routerCoordinatorCodex === true
                ? msg("No worker limits")
                : msg("Goes first when Claude usage is short"),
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
  ];
}

export interface LeadMenuState {
  readonly marked: boolean;
  /** Other threads report to it, so marking it is likely what the user came for. */
  readonly hasReporters: boolean;
}

/** The lead entry of a thread's menu. Delegated children and side chats have no row to mark. */
export function leadMenuState(
  thread: EnvironmentThreadShell,
  threads: ReadonlyArray<EnvironmentThreadShell>,
): LeadMenuState | undefined {
  if (thread.lineage.relationshipToParent === "subagent" || thread.lineage.sideChat === true)
    return undefined;
  return {
    marked: thread.lead === true,
    hasReporters: reportFoldMenuState({ ...thread, foldChildren: true }, threads) !== undefined,
  };
}

/** First in the menu of a thread that others report to, else after Pin. */
export function leadMenuItems(
  state: { readonly lead?: LeadMenuState | undefined },
  place: "first" | "after-pin",
  resolve: MessageResolver,
): ReadonlyArray<ContextMenuItem<ThreadActionMenuId>> {
  if (state.lead === undefined || state.lead.hasReporters !== (place === "first")) return [];
  return [
    {
      id: "lead",
      label: state.lead.marked ? resolve(msg("Unmark as lead")) : resolve(msg("Mark as lead")),
      icon: "flag",
    },
  ];
}

/**
 * The sidebar row menu is text only and keeps upstream's short layout, so the same settings sit
 * under one Thread settings submenu, or show directly when there is only one.
 */
export function buildSidebarForkThreadSettingsItems(
  state: ForkThreadSettingsMenuState,
  resolve: MessageResolver,
): ReadonlyArray<ContextMenuItem<ThreadActionMenuId>> {
  const children = buildForkThreadSettingsMenuItems(state, resolve).map(
    ({ icon: _icon, ...item }) => item,
  );
  if (children.length <= 1) return children;
  return [{ id: "thread-settings", label: resolve(msg("Thread settings")), children }];
}
