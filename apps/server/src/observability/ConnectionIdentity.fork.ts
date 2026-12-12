/**
 * Fork: `GET /ws` spans are written only at socket close, so this child span names the client at
 * open; it is never routine, so sampling keeps it. `ws.rpc.*` spans link to the connection span,
 * so `links[0].spanId === open.parentSpanId` joins a call to its client. No tokens go here.
 */
import * as Effect from "effect/Effect";

import type { AuthenticatedSession } from "../auth/EnvironmentAuth.ts";

export const CONNECTION_OPEN_SPAN_NAME = "ws.connection.open";

export const recordConnectionIdentity = (
  session: Pick<AuthenticatedSession, "sessionId" | "subject" | "method" | "clientLabel">,
  client: { readonly surface?: string },
) =>
  Effect.void.pipe(
    Effect.withSpan(CONNECTION_OPEN_SPAN_NAME, {
      attributes: {
        "t3.auth.session_id": session.sessionId,
        "t3.auth.subject": session.subject,
        "t3.auth.method": session.method,
        ...(session.clientLabel === undefined ? {} : { "t3.auth.label": session.clientLabel }),
        ...(client.surface === undefined ? {} : { "t3.client.surface": client.surface }),
      },
    }),
  );
