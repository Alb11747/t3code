import { scopeThreadRef } from "@t3tools/client-runtime/environment";
import type { ComponentProps } from "react";

import { useThreadShell } from "../../state/entities";
import { SidebarThreadRow, SortableThreadRow } from "./SidebarThreadRow";

/**
 * A thread drawn inside its owner's folder. It is not one of the list's sortable rows, so it
 * cannot be dragged; it reads the live shell like a sortable row does.
 */
export function SidebarReportChildRow(props: ComponentProps<typeof SortableThreadRow>) {
  const {
    sortableId: _sortableId,
    sortableDisabled: _disabled,
    contextDrag: _drag,
    ...row
  } = props;
  const liveThread = useThreadShell(scopeThreadRef(row.thread.environmentId, row.thread.id));
  return <SidebarThreadRow {...row} thread={liveThread ?? row.thread} />;
}
