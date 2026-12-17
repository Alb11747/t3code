/**
 * Fork: a standalone direct agent FYI attached to a run joins the `messages` view. The fold marks
 * its notification completed before the provider accepts the prompt; a refused prompt restores it
 * to pending, so restored or uncertain FYIs stay out. FYIs coalesced into a reporting thread's
 * report have no item of their own. Neither state says the agent read it.
 */
export const ATTACHED_FYI_ITEM_SQL = `(type = 'notification' AND status = 'completed'
  AND json_valid(payload_json) AND json_extract(payload_json, '$.source.kind') IS 'agent_fyi')`;

export const ATTACHED_FYI_TITLE = "FYI attached to this run (not a read receipt)";
