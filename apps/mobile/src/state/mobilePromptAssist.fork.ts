import { createMobilePromptAssist } from "@t3tools/client-runtime/mobile-prompt-assist";
import { appAtomRegistry } from "./atom-registry";
import { uuidv4 as uuid } from "../lib/uuid";
import { threadEnvironment, environmentThreadDetails } from "./threads";
import { serverEnvironment } from "./server";
export const assist = createMobilePromptAssist(
  appAtomRegistry,
  threadEnvironment,
  environmentThreadDetails,
  serverEnvironment,
  uuid,
);
