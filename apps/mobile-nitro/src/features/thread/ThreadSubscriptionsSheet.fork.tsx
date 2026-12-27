import { useAtomValue } from "@effect/atom-react";
import { errorDisplayMessage } from "@t3tools/client-runtime/errors";
import {
  isAtomCommandInterrupted,
  runAtomCommand,
  squashAtomCommandFailure,
} from "@t3tools/client-runtime/state/runtime";
import type { EnvironmentThreadShell } from "@t3tools/client-runtime/state/shell";
import {
  createThreadSubscriptionsAtoms,
  editSources,
  pastedSubscription,
  subscriptionKey,
  subscriptionCandidates,
  subscriptionDeadlineChoices,
  subscriptionDeadlineLabel,
  subscriptionsShownKey,
  type ThreadSubscriptionEdit,
  type ThreadSubscriptionRow,
} from "@t3tools/client-runtime/state/thread-subscriptions";
import { quietThreadShellList } from "@t3tools/client-runtime/state/threads";
import { AuthOrchestrationOperateScope } from "@t3tools/contracts/auth";
import type { ScopedThreadRef } from "@t3tools/contracts/environment";
import type { ThreadSubscription } from "@t3tools/contracts/threadSubscriptions.fork";
import { msg } from "gt-i18n";
import { useState } from "react";
import { type StackNavigationProp, useNavigation, useRoute } from "nitro-ui-navigation";
import { Text, TextInput, View } from "nitro-ui-renderer";

import { m as mNow, useMessages } from "../../i18n/messages.ts";
import type { DetailRoutes } from "../../routes.ts";
import { appAtomRegistry } from "../../state/registry.ts";
import { useEnvironmentScope } from "../../state/server.ts";
import { useThreadSearch } from "../../state/threadList.ts";
import {
  environmentProjects,
  environmentThreadShells,
  threadEnvironment,
} from "../../state/threads.ts";
import { GroupedRow, GroupedSection } from "../../ui/Grouped.tsx";
import { Icon } from "../../ui/Icon.tsx";
import { Pressable } from "../../ui/Pressable.tsx";
import { ScrollPage } from "../../ui/ScrollPage.tsx";
import { useTheme } from "../../ui/theme.ts";
import { dismissKeyboard } from "../../ui/uikit.ts";
import { ChoiceRow, Note } from "../settings/controls.tsx";

const threadSubscriptionsAtom = createThreadSubscriptionsAtoms(
  environmentThreadShells.environmentThreadsAtom,
);
// Only this picker reads it, so it reseeds from live rows each time the picker opens.
const candidateShellsAtom = quietThreadShellList(environmentThreadShells.visibleThreadShellsAtom);

/** apps/mobile's ThreadSubscriptionsSheet: who this thread gets reports from, and who gets its. */
export function ThreadSubscriptionsSheet() {
  const { environmentId, threadId } = useRoute().params as DetailRoutes["ThreadSubscriptions"];
  // The open picker and an edit in flight belong to one thread.
  return (
    <ThreadSubscriptions
      key={`${environmentId}:${threadId}`}
      environmentId={environmentId}
      threadId={threadId}
    />
  );
}

function ThreadSubscriptions({ environmentId, threadId }: ScopedThreadRef) {
  const theme = useTheme();
  const m = useMessages();
  const navigation = useNavigation<StackNavigationProp<DetailRoutes>>();
  const view = useAtomValue(threadSubscriptionsAtom({ environmentId, threadId }));
  const canOperate = useEnvironmentScope(environmentId, AuthOrchestrationOperateScope);
  const [picking, setPicking] = useState(false);
  const [editedFrom, setEditedFrom] = useState<string | null>(null);
  const [error, setError] = useState<string | null>(null);

  const canEdit = canOperate && view.loaded;
  const shown = subscriptionsShownKey(view);
  // Each edit sends the whole list, so the next one waits until this one shows.
  if (editedFrom !== null && editedFrom !== shown) setEditedFrom(null);
  const locked = !canEdit || editedFrom === shown;

  const update = async (edit: ThreadSubscriptionEdit) => {
    setEditedFrom(shown);
    setError(null);
    const result = await runAtomCommand(
      appAtomRegistry,
      threadEnvironment.updateMetadata,
      { environmentId, input: { threadId, ...edit } },
      { reportFailure: false },
    );
    if (result._tag !== "Failure") return;
    setEditedFrom(null);
    if (isAtomCommandInterrupted(result)) return;
    setError(
      errorDisplayMessage(squashAtomCommandFailure(result), mNow) ??
        mNow(msg("Could not update subscriptions")),
    );
  };
  const removeSource = (row: ThreadSubscriptionRow) =>
    void update(editSources(view.subscribeTo, row, true));

  const threadRow = (row: ThreadSubscriptionRow, onRemove?: () => void) => {
    const title = row.title ?? m(msg("Unavailable thread"));
    return (
      <View key={subscriptionKey(row)} layout={{ flexDirection: "row", alignItems: "center" }}>
        <View layout={{ flex: 1 }}>
          <GroupedRow
            icon="bubble.left"
            title={title}
            {...(row.blocked === undefined
              ? {}
              : { subtitle: m(msg`Blocked: ${{ reason: row.blocked }}`) })}
            onPress={() =>
              navigation.replace("Thread", {
                environmentId: row.environmentId ?? environmentId,
                threadId: row.threadId,
                title: row.title ?? "",
                subtitle: "",
              })
            }
          />
        </View>
        {onRemove === undefined ? null : (
          <Pressable
            disabled={locked}
            onPress={onRemove}
            layout={{ width: 48, height: 48, alignItems: "center", justifyContent: "center" }}
            style={{ opacity: locked ? 0.4 : 1 }}
          >
            <Icon name="xmark" size={16} color={theme.iconMuted} />
          </Pressable>
        )}
      </View>
    );
  };

  if (picking && canEdit) {
    return (
      <SourcePicker
        listener={{ environmentId, threadId }}
        subscribeTo={view.subscribeTo}
        disabled={locked}
        onCancel={() => setPicking(false)}
        onSelect={(entry) => {
          dismissKeyboard();
          setPicking(false);
          void update(editSources(view.subscribeTo, entry));
        }}
      />
    );
  }

  return (
    <ScrollPage
      gap={24}
      paddingTop={16}
      paddingBottom={24}
      paddingHorizontal={16}
      background={theme.sheet}
    >
      {error === null ? null : (
        <Note key="error" tone="danger">
          {error}
        </Note>
      )}
      {view.sources.length > 0 || canEdit ? (
        <GroupedSection
          key="sources"
          title={m(msg("Subscribed to"))}
          footer={m(msg("Each finished turn of these threads arrives here as one short report."))}
          separated
        >
          {view.sources.map((row) => threadRow(row, canEdit ? () => removeSource(row) : undefined))}
          {canEdit ? (
            <GroupedRow
              key="add"
              icon="plus"
              title={m(msg("Subscribe to a thread's reports"))}
              disabled={locked}
              onPress={() => setPicking(true)}
            />
          ) : null}
        </GroupedSection>
      ) : null}
      {view.sources.length > 0 ? (
        <GroupedSection
          key="deadline"
          title={m(msg("Batch deadline"))}
          footer={m(
            msg(
              "Reports wait for this thread's next turn. A deadline wakes the thread if that takes longer.",
            ),
          )}
        >
          {subscriptionDeadlineChoices(view.deliverWithinMinutes).map((minutes) => (
            <ChoiceRow
              key={minutes ?? "next-turn"}
              title={subscriptionDeadlineLabel(minutes, m)}
              selected={minutes === view.deliverWithinMinutes}
              disabled={locked}
              onPress={() => {
                if (minutes !== view.deliverWithinMinutes)
                  void update({ subscriptionDeliverWithinMinutes: minutes });
              }}
            />
          ))}
        </GroupedSection>
      ) : null}
      {view.subscribers.length > 0 ? (
        <GroupedSection key="subscribers" title={m(msg("Subscribers"))} separated>
          {view.subscribers.map((row) => threadRow(row))}
        </GroupedSection>
      ) : null}
      {!canEdit && view.sources.length === 0 && view.subscribers.length === 0 ? (
        <Note key="empty">{m(msg("No subscriptions"))}</Note>
      ) : null}
    </ScrollPage>
  );
}

function SourcePicker(props: {
  readonly listener: ScopedThreadRef;
  readonly subscribeTo: ReadonlyArray<ThreadSubscription>;
  readonly disabled: boolean;
  readonly onCancel: () => void;
  readonly onSelect: (entry: ThreadSubscription) => void;
}) {
  const theme = useTheme();
  const m = useMessages();
  const [query, setQuery] = useState("");
  // Mounts older settled threads matching the query, which shells may leave out.
  const linked = pastedSubscription(query, props.listener.environmentId, props.subscribeTo);
  const search = useThreadSearch([props.listener.environmentId], query, { titlesOnly: true });
  const projects = useAtomValue(environmentProjects.projectsAtom);
  const projectNameOf = (thread: EnvironmentThreadShell) =>
    projects.find(
      (project) =>
        project.environmentId === thread.environmentId && project.id === thread.projectId,
    )?.title;
  const threads = subscriptionCandidates(
    useAtomValue(candidateShellsAtom),
    props.listener,
    props.subscribeTo,
    query,
    projectNameOf,
  );
  return (
    <ScrollPage
      lazy
      gap={16}
      paddingTop={16}
      paddingBottom={24}
      paddingHorizontal={16}
      background={theme.sheet}
    >
      <GroupedSection key="back">
        <GroupedRow
          icon="chevron.left"
          title={m(msg("Back to subscriptions"))}
          onPress={() => {
            dismissKeyboard();
            props.onCancel();
          }}
        />
      </GroupedSection>
      <View
        key="search"
        layout={{
          height: 44,
          flexDirection: "row",
          alignItems: "center",
          gap: 8,
          paddingLeft: 12,
          paddingRight: 12,
        }}
        style={{ background: theme.subtle, cornerRadius: 10 }}
      >
        <Icon name="magnifyingglass" size={14} color={theme.iconMuted} />
        <TextInput
          defaultValue=""
          placeholder={m(msg("Search threads, including older ones"))}
          onTextChanged={(change) => setQuery(change.text)}
          layout={{ flex: 1, height: 40 }}
        />
      </View>
      {linked ? (
        <GroupedSection key="linked">
          <GroupedRow
            title={linked.threadId}
            subtitle={linked.environmentId}
            disabled={props.disabled}
            onPress={() => props.onSelect(linked)}
          />
        </GroupedSection>
      ) : threads.length === 0 ? (
        <Text key="empty" fontSize={14} color={theme.muted}>
          {search.isPending
            ? m(msg("Searching…"))
            : search.failed
              ? m(msg("Search failed"))
              : m(msg("No matching threads"))}
        </Text>
      ) : (
        <GroupedSection key="threads" separated>
          {threads.map((thread) => {
            const project = projectNameOf(thread);
            return (
              <GroupedRow
                key={thread.id}
                title={thread.title.trim() || m(msg("Untitled thread"))}
                {...(project === undefined ? {} : { subtitle: project })}
                disabled={props.disabled}
                onPress={() => props.onSelect({ threadId: thread.id })}
              />
            );
          })}
        </GroupedSection>
      )}
    </ScrollPage>
  );
}
