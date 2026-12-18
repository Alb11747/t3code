import * as Layer from "effect/Layer";

import { IssueWatchService } from "./IssueWatchService.fork.ts";

/** For tests that only resolve the fork's issue-watch toolkit and never call it. */
export const layerUnused = Layer.mock(IssueWatchService)({});
