import { OrchestratorMcpFailure } from "@t3tools/contracts/orchestratorMcp";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";

import * as PeerForwarding from "../peer/PeerForwarding.ts";
import { descriptorOf, layerLinkingEnvironment } from "../peer/PeerLinks.testkit.ts";
import { PeerMcpClient } from "../peer/PeerMcpClient.ts";

const ownerReply = <S extends Schema.Decoder<unknown>>(schema: S) =>
  Schema.decodeUnknownEffect(schema)({ threadId: "owner" }).pipe(Effect.orDie);

/** Forward through the normal caller and mode checks, replacing only the peer transport. */
export function launchPeer() {
  const peer = {
    archived: true,
    calls: [] as Array<Parameters<PeerMcpClient["Service"]["call"]>[0]>,
  };
  const layer = PeerForwarding.layer.pipe(
    Layer.provide(
      Layer.succeed(PeerMcpClient, {
        call: (input) => {
          peer.calls.push(input);
          return peer.archived
            ? Effect.fail(
                new OrchestratorMcpFailure({
                  code: "invalid_request",
                  message: "Archived owner.",
                }),
              )
            : ownerReply(input.success);
        },
      }),
    ),
    Layer.provide(layerLinkingEnvironment(descriptorOf("worker", "Worker"))),
  );
  return { peer, layer };
}
