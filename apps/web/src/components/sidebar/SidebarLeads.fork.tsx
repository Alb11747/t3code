import {
  closestCenter,
  DndContext,
  type AutoScrollOptions,
  type DragEndEvent,
  type DragStartEvent,
  type SensorDescriptor,
  type SensorOptions,
} from "@dnd-kit/core";
import { restrictToFirstScrollableAncestor, restrictToVerticalAxis } from "@dnd-kit/modifiers";
import {
  arrayMove,
  SortableContext,
  useSortable,
  verticalListSortingStrategy,
} from "@dnd-kit/sortable";
import { CSS } from "@dnd-kit/utilities";
import { scopeThreadRef } from "@t3tools/client-runtime/environment";
import { AuthOrchestrationOperateScope } from "@t3tools/contracts/auth";
import type { EnvironmentId } from "@t3tools/contracts/baseSchemas";
import { useGT } from "gt-react";
import { createContext, memo, use, type ComponentProps, type ReactNode } from "react";

import { cn } from "~/lib/utils";
import { useQuietThreadShell } from "../../state/entities";
import { useEnvironmentScope } from "../../state/session";
import { animateSidebarLayoutChanges } from "../Sidebar.logic";
import { CollapsibleSectionHeader } from "../ui/collapsible-section-header";
import { SidebarRunningCount, SidebarUnreadAnswerDot } from "./SidebarLeadTraits.fork";
import {
  SIDEBAR_SORTABLE_DRAG_DISABLED,
  SIDEBAR_SORTABLE_DRAG_ENABLED,
  SidebarThreadRow,
  type SortableThreadRow,
  type SortableThreadRowBag,
} from "./SidebarThreadRow";

const LEAD_MODIFIERS = [restrictToVerticalAxis, restrictToFirstScrollableAncestor];
const DND_ACCESSIBILITY = { container: document.body };
const noRef = () => {};

/**
 * Fork: the Leads section's own drag area. The list below plans its drops across its sections and
 * their neighbors, which leads take no part in, so the two never share a context.
 */
export function SidebarLeadsDragArea(props: {
  readonly leadKeys: readonly string[];
  readonly sensors: SensorDescriptor<SensorOptions>[];
  readonly autoScroll: AutoScrollOptions;
  readonly onDragStart: (leadKey: string) => void;
  readonly onReorder: (leadKey: string, orderedKeys: readonly string[]) => void;
  readonly children: ReactNode;
}) {
  const { leadKeys, onReorder } = props;
  const handleDragEnd = (event: DragEndEvent) => {
    // dnd-kit publishes `over` in an effect, one commit behind the measured collisions.
    const overId = event.collisions?.[0]?.id ?? event.over?.id;
    const from = leadKeys.indexOf(String(event.active.id));
    const to = leadKeys.indexOf(String(overId));
    if (from === -1 || to === -1 || from === to) return;
    onReorder(String(event.active.id), arrayMove([...leadKeys], from, to));
  };
  return (
    <DndContext
      accessibility={DND_ACCESSIBILITY}
      sensors={props.sensors}
      autoScroll={props.autoScroll}
      collisionDetection={closestCenter}
      modifiers={LEAD_MODIFIERS}
      onDragStart={(event: DragStartEvent) => props.onDragStart(String(event.active.id))}
      onDragEnd={handleDragEnd}
    >
      <SortableContext items={[...leadKeys]} strategy={verticalListSortingStrategy}>
        {props.children}
      </SortableContext>
    </DndContext>
  );
}

const LeadDrag = createContext<SortableThreadRowBag | undefined>(undefined);

/** Fork: a lead with the open part of its folder; both move together. */
export function SidebarLeadBlock(props: {
  readonly leadKey: string;
  readonly environmentId: EnvironmentId;
  readonly disabled: boolean;
  readonly children: ReactNode;
}) {
  const canOperate = useEnvironmentScope(props.environmentId, AuthOrchestrationOperateScope);
  const { listeners, setNodeRef, transform, transition, isDragging } = useSortable({
    id: props.leadKey,
    disabled:
      props.disabled || !canOperate
        ? SIDEBAR_SORTABLE_DRAG_DISABLED
        : SIDEBAR_SORTABLE_DRAG_ENABLED,
    animateLayoutChanges: animateSidebarLayoutChanges,
  });
  return (
    <li
      ref={setNodeRef}
      data-lead-block
      className={cn("list-none", isDragging && "relative z-20 rounded-md bg-sidebar")}
      style={{ transform: CSS.Translate.toString(transform), transition }}
    >
      <ul role="presentation" className="flex flex-col gap-px">
        <LeadDrag
          value={{
            listeners,
            // The block carries the row, so the row itself takes no offset.
            setNodeRef: noRef,
            transform: null,
            transition: undefined,
            isDragging,
          }}
        >
          {props.children}
        </LeadDrag>
      </ul>
    </li>
  );
}

/** Fork: the lead's own row, the block's drag handle. */
export const SidebarLeadRow = memo(function SidebarLeadRow(
  props: ComponentProps<typeof SortableThreadRow>,
) {
  const { sortableId: _id, sortableDisabled: _disabled, contextDrag: _drag, ...row } = props;
  const bag = use(LeadDrag);
  const liveThread = useQuietThreadShell(scopeThreadRef(row.thread.environmentId, row.thread.id));
  return <SidebarThreadRow {...row} thread={liveThread ?? row.thread} sortable={bag} />;
});

/** Fork: folds the section to this line, which keeps the total and an unread answer in view. */
export function SidebarLeadsHeader(props: {
  readonly count: number;
  readonly runningCount: number;
  readonly unread: boolean;
  readonly expanded: boolean;
  readonly onToggle: () => void;
}) {
  const gt = useGT();
  return (
    <li
      data-testid="sidebar-leads-header"
      data-thread-selection-safe
      className="relative mx-0.5 h-8 list-none"
    >
      <CollapsibleSectionHeader
        data-sidebar-row="shelf:leads"
        data-testid="sidebar-leads-shelf-toggle"
        onClick={props.onToggle}
        expanded={props.expanded}
        accessory={
          <span className="flex shrink-0 items-center gap-1.5 font-normal tabular-nums">
            {!props.expanded && props.unread ? <SidebarUnreadAnswerDot /> : null}
            <SidebarRunningCount count={props.runningCount} />
            {props.count}
          </span>
        }
      >
        {gt({ context: "sidebar section" })`Leads`}
      </CollapsibleSectionHeader>
    </li>
  );
}
