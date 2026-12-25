import { useAtomValue } from "@effect/atom-react";
import { threadLimitRows } from "@t3tools/client-runtime/state/thread-compaction-limits";
import type { ScopedThreadRef } from "@t3tools/contracts/environment";
import { formatTokens } from "@t3tools/shared/usageFormat";
import * as Atom from "effect/reactivity/Atom";
import { msg } from "gt-i18n";
import { Text, View } from "nitro-ui-renderer";

import { useLocale, useMessages } from "../../i18n/messages.ts";
import { serverEnvironment } from "../../state/server.ts";
import { environmentThreadDetails, environmentThreadShells } from "../../state/threads.ts";
import { useTheme } from "../../ui/theme.ts";

const NONE = Atom.make(null);

/** apps/mobile's compaction limits of a thread, in few lines to leave the models their room. */
export function ThreadCompactionLimits(props: { readonly threadRef: ScopedThreadRef }) {
  const { threadRef } = props;
  const m = useMessages();
  const locale = useLocale();
  const theme = useTheme();
  // A new-thread draft has no shell, and the server no thread to read.
  const exists = useAtomValue(
    environmentThreadShells.threadShellAtom(threadRef),
    (shell) => shell !== null,
  );
  const structure = useAtomValue(
    exists ? environmentThreadDetails.quietThreadAtom(threadRef) : NONE,
  );
  const config = useAtomValue(serverEnvironment.configValueAtom(threadRef.environmentId));
  if (structure === null) return null;
  const rows = threadLimitRows(
    structure.projection,
    config,
    (tokens) => formatTokens(tokens, locale),
    m,
  );
  if (rows.length === 0) return null;
  return (
    <View layout={{ gap: 4, paddingLeft: 6, paddingRight: 6 }}>
      <Text fontSize={13} fontWeight="semibold" color={theme.secondary}>
        {m(msg("Compaction limits"))}
      </Text>
      {rows.map((row) => (
        <Text key={row.name} fontSize={13} color={theme.secondary} numberOfLines={0}>
          {`${row.label} ${row.value} · ${row.source}`}
        </Text>
      ))}
      {rows.map((row) =>
        row.warning === null ? null : (
          <Text
            key={`warning:${row.name}`}
            fontSize={13}
            color={theme.warningForeground}
            numberOfLines={0}
          >
            {`${row.label}: ${row.warning}`}
          </Text>
        ),
      )}
    </View>
  );
}
