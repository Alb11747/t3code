import { createMobilePromptAssist } from "@t3tools/client-runtime/mobile-prompt-assist";
import { appAtomRegistry } from "./registry.ts";
import { randomUUID as uuid } from "../platform/native.ts";
import { threadEnvironment, environmentThreadDetails } from "./threads.ts";
import { serverEnvironment } from "./server.ts";
export const assist = createMobilePromptAssist(
  appAtomRegistry,
  threadEnvironment,
  environmentThreadDetails,
  serverEnvironment,
  uuid,
);
