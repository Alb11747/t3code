import { resolveSidebarSweepKeys } from "../Sidebar.logic";

const SECOND_ROW = "second-row:";

/** The id of the extra row of a thread that is drawn in Needs you and in Leads. */
export const secondRowId = (threadKey: string) => `${SECOND_ROW}${threadKey}`;

export const rowThreadKey = (rowId: string) =>
  rowId.startsWith(SECOND_ROW) ? rowId.slice(SECOND_ROW.length) : rowId;

/** The threads whose rows lie between two rows on screen, each once. */
export function sweptThreadKeys(input: {
  readonly rowIds: readonly string[];
  readonly originRowId: string;
  readonly targetRowId: string;
  readonly canApply: (threadKey: string) => boolean;
}): string[] {
  const rows = resolveSidebarSweepKeys(input.rowIds, input.originRowId, input.targetRowId, (id) =>
    input.canApply(rowThreadKey(id)),
  );
  return [...new Set(rows.map(rowThreadKey))];
}
