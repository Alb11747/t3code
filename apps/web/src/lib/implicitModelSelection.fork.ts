import type { ModelSelection } from "@t3tools/contracts/modelSelection";

/**
 * Fork: whether a new thread's model came from defaults rather than the user, so the server may
 * start it on the fallback model while Codex is out. An explicit pick never is. A project default
 * outranks the sticky provider for new threads, so it decides when set; otherwise a sticky
 * provider is the user's earlier choice.
 */
export function isImplicitNewThreadModel(input: {
  readonly selection: ModelSelection;
  readonly explicit: boolean;
  readonly projectDefault: ModelSelection | null;
  readonly hasStickyProvider: boolean;
}): boolean {
  if (input.explicit) return false;
  if (input.projectDefault !== null)
    return (
      input.projectDefault.instanceId === input.selection.instanceId &&
      input.projectDefault.model === input.selection.model
    );
  return !input.hasStickyProvider;
}
