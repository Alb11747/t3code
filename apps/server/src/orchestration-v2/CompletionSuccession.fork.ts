import type { OrchestrationV2ProviderThread } from "@t3tools/contracts/orchestrationV2";

/**
 * A switch between accounts of one provider can resume the same native conversation. It writes no
 * context handoff, so the shared native ID is what proves the second conversation has the first.
 */
export function sharesNativeConversation(
  left: Pick<OrchestrationV2ProviderThread, "driver" | "nativeThreadRef">,
  right: Pick<OrchestrationV2ProviderThread, "driver" | "nativeThreadRef">,
): boolean {
  return (
    left.driver === right.driver &&
    left.nativeThreadRef?.strength === "strong" &&
    right.nativeThreadRef?.strength === "strong" &&
    left.nativeThreadRef.nativeId !== null &&
    left.nativeThreadRef.nativeId === right.nativeThreadRef.nativeId
  );
}
