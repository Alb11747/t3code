import { assert, it } from "@effect/vitest";
import { DEFAULT_SERVER_SETTINGS } from "@t3tools/contracts/settings";
import { ThreadId } from "@t3tools/contracts/baseSchemas";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Layer from "effect/Layer";
import { ServerSettingsService } from "../serverSettings.ts";
import { resolveThreadAlias } from "./ThreadAlias.fork.ts";

it.effect("an accepted alias send retries on the original thread after retargeting", () =>
  Effect.gen(function* () {
    const original = ThreadId.make("thread:old-coordinator");
    const current = ThreadId.make("thread:new-coordinator");
    const earlier = Effect.succeed(original);
    const fresh = Effect.succeed(null);
    yield* Effect.gen(function* () {
      assert.equal(yield* resolveThreadAlias("@coordinator", earlier), original);
      assert.equal(yield* resolveThreadAlias("@coordinator", fresh), current);
      const unresolved = yield* Effect.exit(resolveThreadAlias("@missing", fresh));
      assert.isTrue(Exit.isFailure(unresolved));
    }).pipe(
      Effect.provide(
        Layer.mock(ServerSettingsService)({
          getSettings: Effect.succeed({
            ...DEFAULT_SERVER_SETTINGS,
            threadAliases: { "@coordinator": current },
          }),
        }),
      ),
    );
  }),
);
