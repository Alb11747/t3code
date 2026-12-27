import { useAtomValue } from "@effect/atom-react";
import { useNavigation, type StaticScreenProps } from "@react-navigation/native";
import { errorDisplayMessage } from "@t3tools/client-runtime/errors";
import {
  isAtomCommandInterrupted,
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
import { AuthOrchestrationOperateScope } from "@t3tools/contracts/auth";
import type { ScopedThreadRef } from "@t3tools/contracts/environment";
import type { ThreadSubscription } from "@t3tools/contracts/threadSubscriptions.fork";
import { T, useGT, useMessages } from "gt-react-native";
import { useRef, useState } from "react";
import { ScrollView, type TextInputInstance, View } from "react-native";
import { useSafeAreaInsets } from "react-native-safe-area-context";

import { AppText as Text } from "../../components/ui/AppText";
import { IconButton } from "../../components/ui/IconButton";
import { ListActionRow } from "../../components/ui/ListActionRow";
import { ListChoiceRow } from "../../components/ui/ListChoiceRow";
import { ListSection } from "../../components/ui/ListSection";
import { ScreenContent } from "../../components/ui/ScreenContent";
import { SearchField } from "../../components/ui/SearchField";
import { SheetHeader } from "../../components/ui/SheetHeader";
import { scopedThreadKey } from "../../lib/scopedEntities";
import { useDestinationThreadShells, useProjects } from "../../state/entities";
import { useThreadSearch } from "../../state/queries";
import { useEnvironmentScope } from "../../state/session";
import { environmentThreadShells, threadEnvironment } from "../../state/threads";
import { useAtomCommand } from "../../state/use-atom-command";
import { useReturnToThread } from "./thread-inspector-navigation";

const threadSubscriptionsAtom = createThreadSubscriptionsAtoms(
  environmentThreadShells.environmentThreadsAtom,
);

/**
 * Fork: the threads this one receives batched reports from, their deadline, and the threads
 * subscribed to it. Only the listener's own list is editable.
 */
export function ThreadSubscriptionsSheet({ route }: StaticScreenProps<ScopedThreadRef>) {
  const { environmentId, threadId } = route.params;
  // The open picker and an edit in flight belong to one thread.
  return <ThreadSubscriptions key={scopedThreadKey(environmentId, threadId)} {...route.params} />;
}

function ThreadSubscriptions({ environmentId, threadId }: ScopedThreadRef) {
  const gt = useGT();
  const m = useMessages();
  const navigation = useNavigation();
  const returnToThread = useReturnToThread();
  const insets = useSafeAreaInsets();
  const view = useAtomValue(threadSubscriptionsAtom({ environmentId, threadId }));
  const canOperate = useEnvironmentScope(environmentId, AuthOrchestrationOperateScope);
  const updateMetadata = useAtomCommand(threadEnvironment.updateMetadata, { reportFailure: false });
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
    const result = await updateMetadata({ environmentId, input: { threadId, ...edit } });
    if (result._tag !== "Failure") return;
    setEditedFrom(null);
    if (isAtomCommandInterrupted(result)) return;
    setError(
      errorDisplayMessage(squashAtomCommandFailure(result), m) ??
        gt`Could not update subscriptions`,
    );
  };
  const removeSource = (row: ThreadSubscriptionRow) =>
    void update(editSources(view.subscribeTo, row, true));

  const showsPicker = picking && canEdit;
  const threadRow = (row: ThreadSubscriptionRow, onRemove?: () => void) => {
    const title = row.title ?? gt`Unavailable thread`;
    return (
      <View key={subscriptionKey(row)} className="flex-row items-center">
        <View className="min-w-0 flex-1">
          <ListActionRow
            icon="bubble.left"
            label={title}
            {...(row.blocked === undefined
              ? {}
              : { description: gt`Blocked: ${{ reason: row.blocked }}` })}
            onPress={() =>
              returnToThread({
                environmentId: row.environmentId ?? environmentId,
                threadId: row.threadId,
              })
            }
          />
        </View>
        {onRemove === undefined ? null : (
          <IconButton
            icon="xmark"
            accessibilityLabel={gt`Unsubscribe from ${{ title }}`}
            disabled={locked}
            onPress={onRemove}
          />
        )}
      </View>
    );
  };

  return (
    <View collapsable={false} className="flex-1 bg-sheet">
      <SheetHeader
        title={showsPicker ? gt`Subscribe to a thread's reports` : gt`Subscriptions`}
        onClose={() => (showsPicker ? setPicking(false) : navigation.goBack())}
      />
      <ScreenContent>
        <ScrollView
          className="flex-1"
          nestedScrollEnabled
          contentInsetAdjustmentBehavior="automatic"
          contentContainerClassName="gap-6 px-4 pt-4"
          contentContainerStyle={{ paddingBottom: Math.max(insets.bottom, 16) + 16 }}
          keyboardShouldPersistTaps="handled"
          automaticallyAdjustKeyboardInsets
        >
          {showsPicker ? (
            <SourcePicker
              listener={{ environmentId, threadId }}
              subscribeTo={view.subscribeTo}
              disabled={locked}
              onSelect={(entry) => {
                setPicking(false);
                void update(editSources(view.subscribeTo, entry));
              }}
            />
          ) : (
            <>
              {error === null ? null : (
                <Text accessibilityRole="alert" className="text-sm text-danger-foreground">
                  {error}
                </Text>
              )}
              {view.sources.length > 0 || canEdit ? (
                <ListSection
                  title={gt`Subscribed to`}
                  footer={gt`Each finished turn of these threads arrives here as one short report.`}
                  separated
                >
                  {view.sources.map((row) =>
                    threadRow(row, canEdit ? () => removeSource(row) : undefined),
                  )}
                  {canEdit ? (
                    <ListActionRow
                      icon="plus"
                      label={gt`Subscribe to a thread's reports`}
                      disabled={locked}
                      onPress={() => setPicking(true)}
                    />
                  ) : null}
                </ListSection>
              ) : null}
              {view.sources.length > 0 ? (
                <ListSection
                  title={gt`Batch deadline`}
                  footer={gt`Reports wait for this thread's next turn. A deadline wakes the thread if that takes longer.`}
                >
                  {subscriptionDeadlineChoices(view.deliverWithinMinutes).map((minutes, index) => (
                    <ListChoiceRow
                      key={minutes ?? "next-turn"}
                      label={subscriptionDeadlineLabel(minutes, m)}
                      selected={minutes === view.deliverWithinMinutes}
                      separated={index > 0}
                      disabled={locked}
                      onPress={() => {
                        if (minutes !== view.deliverWithinMinutes)
                          void update({ subscriptionDeliverWithinMinutes: minutes });
                      }}
                    />
                  ))}
                </ListSection>
              ) : null}
              {view.subscribers.length > 0 ? (
                <ListSection title={gt`Subscribers`} separated>
                  {view.subscribers.map((row) => threadRow(row))}
                </ListSection>
              ) : null}
              {!canEdit && view.sources.length === 0 && view.subscribers.length === 0 ? (
                <Text className="text-sm text-foreground-muted">
                  <T>No subscriptions</T>
                </Text>
              ) : null}
            </>
          )}
        </ScrollView>
      </ScreenContent>
    </View>
  );
}

function SourcePicker(props: {
  readonly listener: ScopedThreadRef;
  readonly subscribeTo: ReadonlyArray<ThreadSubscription>;
  readonly disabled: boolean;
  readonly onSelect: (entry: ThreadSubscription) => void;
}) {
  const gt = useGT();
  const inputRef = useRef<TextInputInstance>(null);
  const [query, setQuery] = useState("");
  // Mounts older settled threads matching the query, which shells may leave out.
  const linked = pastedSubscription(query, props.listener.environmentId, props.subscribeTo);
  const search = useThreadSearch([props.listener.environmentId], query, { titlesOnly: true });
  const projects = useProjects();
  const projectNameOf = (thread: EnvironmentThreadShell) =>
    projects.find(
      (project) =>
        project.environmentId === thread.environmentId && project.id === thread.projectId,
    )?.title;
  const threads = subscriptionCandidates(
    useDestinationThreadShells(),
    props.listener,
    props.subscribeTo,
    query,
    projectNameOf,
  );
  return (
    <>
      <View className="flex-row">
        <SearchField
          inputRef={inputRef}
          autoFocus={false}
          accessibilityLabel={gt`Search threads`}
          clearAccessibilityLabel={gt`Clear thread search`}
          placeholder={gt`Search threads, including older ones`}
          value={query}
          onChangeText={setQuery}
        />
      </View>
      {linked ? (
        <ListSection separated>
          <ListActionRow
            label={linked.threadId}
            description={linked.environmentId}
            disabled={props.disabled}
            onPress={() => props.onSelect(linked)}
          />
        </ListSection>
      ) : threads.length === 0 ? (
        <Text className="text-center text-sm text-foreground-muted">
          {search.isPending
            ? gt`Searching…`
            : search.failed
              ? gt`Search failed`
              : gt`No matching threads`}
        </Text>
      ) : (
        <ListSection separated>
          {threads.map((thread) => (
            <ListActionRow
              key={thread.id}
              label={thread.title.trim() || gt`Untitled thread`}
              description={projectNameOf(thread)}
              disabled={props.disabled}
              onPress={() => props.onSelect({ threadId: thread.id })}
            />
          ))}
        </ListSection>
      )}
    </>
  );
}
