import type * as Scope from "effect/Scope";
import { expect, it } from "@effect/vitest";
import { ThreadId } from "@t3tools/contracts/baseSchemas";
import * as Effect from "effect/Effect";
import * as DeviceService from "./DeviceService.ts";

export function runDeviceServiceForkSuite<E>({
  fixture,
}: {
  fixture: () => Effect.Effect<
    {
      service: Pick<
        DeviceService.DeviceService["Service"],
        "configure" | "open" | "list" | "state"
      >;
      connection: { adbDevices: { code: number; stdout: string; stderr: string } | undefined };
      requests: readonly string[];
    },
    E,
    Scope.Scope
  >;
}) {
  it.effect.each(["offline", "gone"] as const)(
    "does not publish a booted emulator when adb reports it %s",
    (state) =>
      Effect.gen(function* () {
        const { service, connection, requests } = yield* fixture();
        const threadId = ThreadId.make("emulator-exited");
        yield* service.configure({ enabled: true });
        const session = yield* service.open({
          threadId,
          deviceId: "Pixel_API_35",
          platform: "android",
        });
        const offline = state === "offline";
        connection.adbDevices = {
          code: 0,
          stdout: `List of devices attached\n${offline ? "emulator-5554\toffline\n" : ""}`,
          stderr: "",
        };

        const listed = yield* service.list;
        const deviceId = offline ? "emulator-5554" : "Pixel_API_35";
        expect(listed.devices).toMatchObject([{ id: deviceId, booted: false }]);
        expect(listed.sessions).toEqual(offline ? [session] : []);
        const error = yield* service
          .open({
            threadId: ThreadId.make("reopening-emulator"),
            deviceId,
            platform: "android",
          })
          .pipe(Effect.flip);
        expect(error._tag).toBe(offline ? "DeviceOperationError" : "DeviceNotFoundError");
        expect(requests.filter((url) => url.endsWith("/boot"))).toHaveLength(offline ? 1 : 2);
        expect((yield* service.state).sessions).toEqual(offline ? [session] : []);
      }),
  );
}
