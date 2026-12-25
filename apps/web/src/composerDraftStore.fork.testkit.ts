import * as Schema from "effect/Schema";
import { scopedThreadKey } from "@t3tools/client-runtime/environment";
import { UsageLimitSourceId } from "@t3tools/contracts/usageLimitSourceId";
import type { ScopedThreadRef } from "@t3tools/contracts/environment";
import { expect, it } from "vite-plus/test";
import { partializeComposerDraftStoreState, useComposerDraftStore } from "./composerDraftStore";
const persistedJson = Schema.fromJsonString(Schema.Unknown);

export function runComposerDraftStoreForkSuite({ threadRef }: { threadRef: ScopedThreadRef }) {
  it("keeps a draft whose only setting is its account choice through hydration", () => {
    const choice = {
      sourceId: UsageLimitSourceId.make("hub"),
      account: "account-0123456789abcdef",
      stall: true,
    };
    const merge = useComposerDraftStore.persist.getOptions().merge!;
    const reload = () =>
      merge(
        Schema.decodeSync(persistedJson)(
          Schema.encodeSync(persistedJson)(
            partializeComposerDraftStoreState(useComposerDraftStore.getState()),
          ),
        ),
        useComposerDraftStore.getInitialState(),
      ).draftsByThreadKey[scopedThreadKey(threadRef)];

    useComposerDraftStore.getState().setAccountChoice(threadRef, choice);
    expect(reload()?.accountChoice).toEqual(choice);

    useComposerDraftStore.getState().setAccountChoice(threadRef, null);
    expect(reload()).toBeUndefined();
  });
}
