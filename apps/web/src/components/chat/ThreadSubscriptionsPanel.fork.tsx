import { useAtomValue } from "@effect/atom-react";
import { scopeThreadRef } from "@t3tools/client-runtime/environment";
import { thrownErrorMessage } from "@t3tools/client-runtime/errors";
import {
  isAtomCommandInterrupted,
  squashAtomCommandFailure,
} from "@t3tools/client-runtime/state/runtime";
import {
  createThreadSubscriptionsAtoms,
  editSources,
  pastedSubscription,
  subscriptionKey,
  subscriptionDeadlineChoices,
  subscriptionDeadlineLabel,
  subscriptionsShownKey,
  type ThreadSubscriptionEdit,
  type ThreadSubscriptionRow,
  type ThreadSubscriptionsView,
} from "@t3tools/client-runtime/state/thread-subscriptions";
import { AuthOrchestrationOperateScope } from "@t3tools/contracts/auth";
import type { EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { useNavigate } from "@tanstack/react-router";
import { T, useGT, useMessages, Var } from "gt-react";
import { BellPlusIcon, ClockIcon, RadioTowerIcon, XIcon } from "lucide-react";
import { useRef, useState } from "react";

import { cn } from "~/lib/utils";
import { useEnvironmentLabel } from "~/state/environments";
import { useEnvironmentScope } from "../../state/session";
import { environmentThreadShells, threadEnvironment } from "../../state/threads";
import { useAtomCommand } from "../../state/use-atom-command";
import { buildThreadRouteParams } from "../../threadRoutes";
import { ThreadLinkPicker } from "../ThreadLinkPicker";
import { CommandItem } from "../ui/command";
import { Dialog, DialogPopup, DialogTitle } from "../ui/dialog";
import { Menu, MenuPopup, MenuRadioGroup, MenuRadioItem, MenuTrigger } from "../ui/menu";
import { SharedTooltipTrigger } from "../ui/shared-tooltip";
import { stackedThreadToast, toastManager } from "../ui/toast";
import { ThreadDetailsControl } from "./ThreadDetailsControl";
import { ThreadDetailsSection } from "./ThreadDetailsSection";
import {
  THREAD_DETAILS_PANEL_ICON_CLASS,
  THREAD_DETAILS_PANEL_LABEL_CLASS,
  THREAD_DETAILS_PANEL_ROW_CONTENT_CLASS,
} from "./threadDetailsPanelStyles";

const NEXT_TURN = "next-turn";
const threadSubscriptionsAtom = createThreadSubscriptionsAtoms(
  environmentThreadShells.environmentThreadsAtom,
);

interface ThreadSubscriptionsPanelProps {
  readonly environmentId: EnvironmentId;
  readonly threadId: ThreadId;
}

/**
 * Fork: the threads this one receives batched reports from, their deadline, and the threads
 * subscribed to it. Only the listener's own list is editable.
 */
export function ThreadSubscriptionsPanel({
  environmentId,
  threadId,
}: ThreadSubscriptionsPanelProps) {
  const gt = useGT();
  const m = useMessages();
  const navigate = useNavigate();
  const view = useAtomValue(threadSubscriptionsAtom(scopeThreadRef(environmentId, threadId)));
  const canOperate = useEnvironmentScope(environmentId, AuthOrchestrationOperateScope);
  const updateMetadata = useAtomCommand(threadEnvironment.updateMetadata, {
    label: "thread subscriptions update",
    reportFailure: false,
  });
  const save = async (edit: ThreadSubscriptionEdit) => {
    const result = await updateMetadata({ environmentId, input: { threadId, ...edit } });
    if (result._tag !== "Failure") return true;
    if (!isAtomCommandInterrupted(result))
      toastManager.add(
        stackedThreadToast({
          type: "error",
          title: gt`Could not update subscriptions`,
          description:
            thrownErrorMessage(squashAtomCommandFailure(result), m) ?? gt`An error occurred.`,
        }),
      );
    return false;
  };
  return (
    <ThreadSubscriptionsEditor
      // The open picker and an edit in flight belong to one thread.
      key={`${environmentId}:${threadId}`}
      environmentId={environmentId}
      threadId={threadId}
      view={view}
      canEdit={canOperate && view.loaded}
      save={save}
      openThread={(id, host) =>
        void navigate({
          to: "/$environmentId/$threadId",
          params: buildThreadRouteParams(scopeThreadRef(host ?? environmentId, id)),
        })
      }
    />
  );
}

export function ThreadSubscriptionsEditor({
  environmentId,
  threadId,
  view,
  canEdit,
  save,
  openThread,
}: ThreadSubscriptionsPanelProps & {
  readonly view: ThreadSubscriptionsView;
  readonly canEdit: boolean;
  /** Resolves to false when the edit was not saved. */
  readonly save: (edit: ThreadSubscriptionEdit) => Promise<boolean>;
  readonly openThread: (id: ThreadId, host?: EnvironmentId) => void;
}) {
  const gt = useGT();
  const m = useMessages();
  const [pickerOpen, setPickerOpen] = useState(false);
  const [editedFrom, setEditedFrom] = useState<string | null>(null);
  const addRef = useRef<HTMLButtonElement>(null);

  const shown = subscriptionsShownKey(view);
  // Each edit sends the whole list, so the next one waits until this one shows.
  if (editedFrom !== null && editedFrom !== shown) setEditedFrom(null);
  const locked = !canEdit || editedFrom === shown;

  const update = async (edit: ThreadSubscriptionEdit) => {
    setEditedFrom(shown);
    if (!(await save(edit))) setEditedFrom(null);
  };
  const add = (id: ThreadId, host?: EnvironmentId) => {
    setPickerOpen(false);
    const entry = host === undefined ? { threadId: id } : { threadId: id, environmentId: host };
    void update(editSources(view.subscribeTo, entry));
  };

  const empty = view.sources.length === 0 && view.subscribers.length === 0;
  if (empty && !canEdit) return null;

  const deadlineLabel = (minutes: number | null) => subscriptionDeadlineLabel(minutes, m);
  const deadline = view.deliverWithinMinutes;

  return (
    <ThreadDetailsSection
      headingId="thread-details-subscriptions-heading"
      title={gt`Subscriptions`}
      showHeading={!empty}
      data-thread-subscriptions-panel
      actions={
        canEdit && !empty ? (
          <SharedTooltipTrigger
            render={
              <ThreadDetailsControl
                ref={addRef}
                size="icon-xs"
                variant="ghost"
                part="icon"
                aria-label={gt`Subscribe to a thread's reports`}
                disabled={locked}
                onClick={() => setPickerOpen(true)}
              >
                <BellPlusIcon className="size-3.5" aria-hidden />
              </ThreadDetailsControl>
            }
            label={<T>Subscribe to a thread's reports</T>}
          />
        ) : null
      }
    >
      <div>
        {empty ? (
          <ThreadDetailsControl
            ref={addRef}
            size="xs"
            variant="ghost"
            part="row"
            tone="muted"
            disabled={locked}
            onClick={() => setPickerOpen(true)}
          >
            <BellPlusIcon className={THREAD_DETAILS_PANEL_ICON_CLASS} aria-hidden />
            <span className={cn("ml-0.5", THREAD_DETAILS_PANEL_LABEL_CLASS)}>
              <T>Subscribe to reports</T>
            </span>
          </ThreadDetailsControl>
        ) : null}
        {view.sources.length > 0 ? (
          <>
            <ul className="m-0 list-none p-0" aria-label={gt`Subscribed to`}>
              {view.sources.map((row) => (
                <SubscriptionRow
                  key={subscriptionKey(row)}
                  row={row}
                  onOpen={() => openThread(row.threadId, row.environmentId)}
                  {...(canEdit
                    ? {
                        onRemove: () => void update(editSources(view.subscribeTo, row, true)),
                        removeDisabled: locked,
                      }
                    : {})}
                />
              ))}
            </ul>
            <Menu>
              <MenuTrigger
                disabled={locked}
                render={
                  <ThreadDetailsControl
                    size="xs"
                    variant="ghost"
                    part="row"
                    tone="muted"
                    aria-label={gt`Batch deadline: ${{ deadline: deadlineLabel(deadline) }}`}
                  />
                }
              >
                <ClockIcon className={THREAD_DETAILS_PANEL_ICON_CLASS} aria-hidden />
                <span className={cn("ml-0.5", THREAD_DETAILS_PANEL_LABEL_CLASS)}>
                  <Var>{deadlineLabel(deadline)}</Var>
                </span>
              </MenuTrigger>
              <MenuPopup align="start" side="bottom">
                <MenuRadioGroup
                  value={deadline === null ? NEXT_TURN : String(deadline)}
                  onValueChange={(value: string) => {
                    const minutes = value === NEXT_TURN ? null : Number(value);
                    if (minutes !== deadline)
                      void update({ subscriptionDeliverWithinMinutes: minutes });
                  }}
                >
                  {subscriptionDeadlineChoices(deadline).map((minutes) => (
                    <MenuRadioItem
                      key={minutes ?? NEXT_TURN}
                      value={minutes === null ? NEXT_TURN : String(minutes)}
                    >
                      {deadlineLabel(minutes)}
                    </MenuRadioItem>
                  ))}
                </MenuRadioGroup>
              </MenuPopup>
            </Menu>
          </>
        ) : null}
        {view.subscribers.length > 0 ? (
          <>
            <h4 className="mt-1 px-2.5 text-2xs font-medium text-muted-foreground select-none">
              <T>Subscribers</T>
            </h4>
            <ul className="m-0 list-none p-0" aria-label={gt`Subscribers`}>
              {view.subscribers.map((row) => (
                <SubscriptionRow
                  key={subscriptionKey(row)}
                  row={row}
                  onOpen={() => openThread(row.threadId, row.environmentId)}
                />
              ))}
            </ul>
          </>
        ) : null}
        {pickerOpen ? (
          <Dialog open onOpenChange={setPickerOpen}>
            <DialogPopup className="max-w-md" finalFocus={addRef} showCloseButton={false}>
              <DialogTitle className="sr-only">
                <T>Subscribe to a thread's reports</T>
              </DialogTitle>
              <ThreadLinkPicker
                environmentId={environmentId}
                pending={locked}
                isLinked={(thread) =>
                  thread.id === threadId ||
                  view.subscribeTo.some(
                    (row) => row.environmentId === undefined && row.threadId === thread.id,
                  )
                }
                renderPastedMatch={(query) => {
                  const ref = pastedSubscription(query, environmentId, view.subscribeTo);
                  return ref ? (
                    <CommandItem
                      value={ref.threadId}
                      disabled={locked}
                      onClick={() => add(ref.threadId, ref.environmentId)}
                    >
                      <Var>{ref.environmentId}</Var> / <Var>{ref.threadId}</Var>
                    </CommandItem>
                  ) : null;
                }}
                onSelect={add}
              />
            </DialogPopup>
          </Dialog>
        ) : null}
      </div>
    </ThreadDetailsSection>
  );
}

function SubscriptionRow({
  row,
  onOpen,
  onRemove,
  removeDisabled,
}: {
  readonly row: ThreadSubscriptionRow;
  readonly onOpen: () => void;
  readonly onRemove?: () => void;
  readonly removeDisabled?: boolean;
}) {
  const gt = useGT();
  const label = useEnvironmentLabel(row.environmentId ?? null);
  const title = label ? `${label} / ${row.threadId}` : (row.title ?? gt`Unavailable thread`);
  return (
    <li className="flex min-w-0 items-center rounded-lg">
      <ThreadDetailsControl
        size="sm"
        variant="ghost"
        part="row"
        className="min-w-0 flex-1"
        title={row.blocked}
        onClick={onOpen}
      >
        <RadioTowerIcon
          className={cn(THREAD_DETAILS_PANEL_ICON_CLASS, row.blocked && "text-warning")}
          aria-hidden
        />
        <span
          className={cn(
            "ml-0.5 min-w-0 truncate",
            THREAD_DETAILS_PANEL_ROW_CONTENT_CLASS,
            row.title === null && "text-muted-foreground",
          )}
        >
          {title}
        </span>
        {row.blocked ? (
          <span className="ml-1 shrink-0 text-2xs text-warning">
            <T context="subscription source cannot deliver reports">Blocked</T>
          </span>
        ) : null}
      </ThreadDetailsControl>
      {onRemove ? (
        <SharedTooltipTrigger
          render={
            <ThreadDetailsControl
              size="icon-xs"
              variant="ghost"
              part="icon"
              aria-label={gt`Unsubscribe from ${{ title }}`}
              disabled={removeDisabled}
              onClick={onRemove}
            >
              <XIcon className="size-3.5" aria-hidden />
            </ThreadDetailsControl>
          }
          label={<T>Unsubscribe</T>}
        />
      ) : null}
    </li>
  );
}
