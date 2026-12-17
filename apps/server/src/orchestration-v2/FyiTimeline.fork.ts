/**
 * Fork: a direct agent FYI attached to a turn's prompt joins the `messages` view. The fold marks
 * its notification completed before the provider accepts the prompt; a refused prompt restores it
 * to pending, so restored or uncertain FYIs stay out. Neither state says the agent read it.
 */
export const ATTACHED_FYI_ITEM_SQL = `(type = 'notification' AND status = 'completed'
  AND json_valid(payload_json) AND json_extract(payload_json, '$.source.kind') IS 'agent_fyi')`;

export const ATTACHED_FYI_TITLE = "FYI attached to this run's prompt (not a read receipt)";
