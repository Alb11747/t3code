import { expect, it } from "vite-plus/test";
import type { useThreadComposerState } from "./use-thread-composer-state";

export function runThreadTaskPermissionsForkSuite({
  grant,
  editOnConfirmation,
  composer,
  enqueueCount,
  clearCount,
}: {
  grant: () => void;
  editOnConfirmation: (text: string) => void;
  composer: () => Pick<ReturnType<typeof useThreadComposerState>, "onSendMessage">;
  enqueueCount: () => number;
  clearCount: () => number;
}) {
  it("keeps a draft edited during the account check instead of sending the old text", async () => {
    grant();
    const { onSendMessage } = composer();
    editOnConfirmation("Keep my draft, and more");
    expect(await onSendMessage()).toBeNull();
    expect(enqueueCount()).toBe(0);
    expect(clearCount()).toBe(0);
    expect(await onSendMessage()).toBe("message");
  });
}
