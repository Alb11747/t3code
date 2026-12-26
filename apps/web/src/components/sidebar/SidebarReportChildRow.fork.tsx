import { scopeThreadRef } from "@t3tools/client-runtime/environment";
import type { ComponentProps, PointerEvent } from "react";

import { useThreadShell } from "../../state/entities";
import { SidebarThreadRow, SortableThreadRow } from "./SidebarThreadRow";

const noRef = () => {};

/**
 * A thread drawn in Needs you or inside its owner's folder. It is not one of the list's sortable
 * rows, so it holds no place to drag it to, but it drags out to the composer like they do. It
 * reads the live shell like a sortable row does.
 */
export function SidebarReportChildRow(
  props: ComponentProps<typeof SortableThreadRow> & {
    readonly onDragOut?: (threadKey: string, event: globalThis.PointerEvent) => void;
  },
) {
  const {
    sortableId,
    sortableDisabled,
    contextDrag: _drag,
    onDragOut,
    ...row
  } = props;
  const liveThread = useThreadShell(scopeThreadRef(row.thread.environmentId, row.thread.id));
  const bag = {
    listeners:
      sortableDisabled || onDragOut === undefined
        ? undefined
        : {
            onPointerDown: ({ nativeEvent }: PointerEvent) => {
              if (nativeEvent.isPrimary && nativeEvent.button === 0)
                onDragOut(sortableId, nativeEvent);
            },
          },
    setNodeRef: noRef,
    transform: null,
    transition: undefined,
    isDragging: false,
  };
  return <SidebarThreadRow {...row} thread={liveThread ?? row.thread} sortable={bag} />;
}
