/**
 * Fork: `GET /ws` spans are written only at socket close, so this child span names the client at
 * open and again every half hour, so a days-old socket's identity outlives trace rotation. Never
 * routine or inherited-unsampled; `ws.rpc.*` spans link to its parent. No tokens go here.
 */
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";

import type { AuthenticatedSession } from "../auth/EnvironmentAuth.ts";

export const CONNECTION_OPEN_SPAN_NAME = "ws.connection.open";
export const CONNECTION_IDENTITY_REPEAT = Duration.minutes(30);

/** Writes the span now and repeats it until the caller's scope (the socket) closes. */
export const recordConnectionIdentity = (
  session: Pick<AuthenticatedSession, "sessionId" | "subject" | "method" | "clientLabel">,
  client: { readonly surface?: string },
) => {
  const open = Effect.void.pipe(
    Effect.withSpan(CONNECTION_OPEN_SPAN_NAME, {
      // A client-sent `traceparent` with sampling off would otherwise hide this span.
      sampled: true,
      attributes: {
        "t3.auth.session_id": session.sessionId,
        "t3.auth.subject": session.subject,
        "t3.auth.method": session.method,
        ...(session.clientLabel === undefined ? {} : { "t3.auth.label": session.clientLabel }),
        ...(client.surface === undefined ? {} : { "t3.client.surface": client.surface }),
      },
    }),
  );
  return open.pipe(
    Effect.andThen(
      open.pipe(Effect.delay(CONNECTION_IDENTITY_REPEAT), Effect.forever, Effect.forkScoped),
    ),
    Effect.asVoid,
  );
};
