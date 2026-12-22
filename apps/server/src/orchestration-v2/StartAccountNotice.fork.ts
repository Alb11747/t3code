/** Fork: names the account of a thread an agent started; see `mcp/StartAccount.fork.ts`. */
const START_ACCOUNT_NOTICE_PREFIX = "message:start-account:";

/** One notice per started run, so a retried start repeats none. */
export const startAccountNoticeId = (key: string) => `${START_ACCOUNT_NOTICE_PREFIX}${key}`;

export const isStartAccountNoticeId = (messageId: string) =>
  messageId.startsWith(START_ACCOUNT_NOTICE_PREFIX);
