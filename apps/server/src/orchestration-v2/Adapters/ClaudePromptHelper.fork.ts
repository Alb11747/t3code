/**
 * Keeps a prompt helper (`lineage.promptHelper`) from changing anything. It shares its parent
 * thread's prompt cache, so the limits cannot touch the system prompt or tool list: a
 * PreToolUse hook refuses every tool not listed here, and ask rules send the writing tools to
 * `canUseTool` for the case where an administrator has turned hooks off.
 */
import type {
  CanUseTool,
  Options as ClaudeOptions,
  HookCallback,
  Settings,
} from "@anthropic-ai/claude-agent-sdk";
import type { RuntimeMode } from "@t3tools/contracts/providerPolicy";

const READ_TOOLS = new Set([
  "AskUserQuestion",
  "Glob",
  "Grep",
  "Read",
  "ToolSearch",
  "WebFetch",
  "WebSearch",
  ...[
    "ci_logs",
    "list_issues",
    "list_thread_issues",
    "list_thread_pull_requests",
    "pull_request_list",
    "pull_request_read",
    "read_issue",
    "t3_message_search",
    "t3_project_list",
    "t3_project_read",
    "t3_thread_list",
    "t3_thread_read",
    "t3_thread_search",
  ].map((tool) => `mcp__t3-code__${tool}`),
]);

const READ_COMMANDS = new Set(["cat", "grep", "head", "ls", "rg", "tail", "wc"]);

// rg, and ugrep where it stands in for grep, have options that run a program or write a file.
// Only known options pass, because both keep gaining new ones.
const SEARCH_LONG_OPTION =
  /^--(?:after-context|before-context|color|context|count|exclude|exclude-dir|extended-regexp|files|files-with-matches|files-without-match|fixed-strings|glob|heading|hidden|ignore-case|include|invert-match|line-number|max-count|max-depth|multiline|no-filename|no-heading|no-ignore|only-matching|perl-regexp|quiet|regexp|smart-case|sort|type|type-not|with-filename|word-regexp)?(?:=.*)?$/;
const DECOMPRESS_OPTION = /^-[^-]*z/i;

const GIT_READ_OPTION =
  /^(?:-\d+|-n|-p|-[SG].*|--|--all|--decorate|--follow|--graph|--name-only|--name-status|--no-merges|--no-patch|--oneline|--patch|--shortstat|--stat|--(?:after|author|before|grep|max-count|since|until)=.*|--(?:format|pretty)=(?!.*%G).*)$/;

/** Splits one simple command, or returns null for anything the shell would expand or chain. */
function simpleCommandWords(command: string): ReadonlyArray<string> | null {
  const word = /(?:[\w./:@%+=,^~-]|'[^'\n\r]*'|"[^"$`\\\n\r!]*")+/y;
  const words: Array<string> = [];
  const text = command.trim();
  let at = 0;
  while (at < text.length) {
    word.lastIndex = at;
    const match = word.exec(text);
    if (match === null) return null;
    words.push(
      match[0].replace(/'([^']*)'|"([^"]*)"/g, (_quoted, single, double) => single ?? double),
    );
    at = word.lastIndex;
    if (at === text.length) break;
    if (!/[ \t]/.test(text[at]!)) return null;
    while (/[ \t]/.test(text[at] ?? "")) at += 1;
  }
  return words;
}

export function isReadOnlyCommand(command: string): boolean {
  const words = simpleCommandWords(command);
  if (words === null) return false;
  const [program, ...args] = words;
  if (program === "git") {
    const [subcommand, conversion, ...options] = args;
    if (subcommand !== "log" && subcommand !== "show") return false;
    // A configured text converter can run a program even for a plain git show.
    if (conversion !== "--no-textconv") return false;
    // Git also accepts shortened options, so only known ones pass: `--output` writes a file.
    return options.every((option) => !option.startsWith("-") || GIT_READ_OPTION.test(option));
  }
  if (program === undefined || !READ_COMMANDS.has(program)) return false;
  if (program !== "rg" && program !== "grep") return true;
  return args.every((arg) =>
    arg.startsWith("--") ? SEARCH_LONG_OPTION.test(arg) : !DECOMPRESS_OPTION.test(arg),
  );
}

/** Why a prompt helper may not run a tool, or null when it may. */
export function promptHelperDenial(toolName: string, toolInput: unknown): string | null {
  if (READ_TOOLS.has(toolName)) return null;
  if (toolName === "Bash") {
    const input = toolInput as Readonly<Record<string, unknown>> | null;
    if (
      typeof input?.command === "string" &&
      input.run_in_background !== true &&
      input.dangerouslyDisableSandbox !== true &&
      isReadOnlyCommand(input.command)
    )
      return null;
    return "This helper only reads. In Bash it can run one plain ls, cat, head, tail, wc, grep, rg, git log --no-textconv or git show --no-textconv command, without pipes, redirects, variables or globs. Use Read, Grep and Glob for the rest.";
  }
  return "This helper only reads and asks questions. It cannot change files or start other work.";
}

const promptHelperToolHook: HookCallback = async (input) => {
  let denial: string | null = "This helper only reads.";
  // A hook that throws lets the tool run.
  try {
    if (input.hook_event_name === "PreToolUse") {
      denial = promptHelperDenial(input.tool_name, input.tool_input);
    }
  } catch {
    // The refusal above stands.
  }
  return denial === null
    ? {}
    : {
        hookSpecificOutput: {
          hookEventName: "PreToolUse",
          permissionDecision: "deny",
          permissionDecisionReason: denial,
        },
      };
};

function withPromptHelperAskRules(settings: Settings | undefined): Settings {
  return {
    ...settings,
    permissions: {
      ...settings?.permissions,
      ask: [
        ...(settings?.permissions?.ask ?? []),
        "Bash",
        "Edit",
        "NotebookEdit",
        "Write",
        "Agent",
        "CronCreate",
        "EnterWorktree",
        "Monitor",
        "PowerShell",
        "SendMessage",
        "Skill",
        "Workflow",
        "mcp__*",
      ],
    },
  };
}

/**
 * Answers a permission request for a helper. Nobody sees a prompt for a hidden thread, so what a
 * supervised thread would ask about is refused, as is anything the user's own ask rules cover.
 */
export function promptHelperRequestDenial(
  toolName: string,
  toolInput: unknown,
  request: {
    readonly runtimeMode: RuntimeMode;
    readonly matchedAskRule: Parameters<CanUseTool>[2]["matchedAskRule"];
  },
): string | null {
  const denial = promptHelperDenial(toolName, toolInput);
  if (denial !== null) return denial;
  const { matchedAskRule: rule } = request;
  const ownRule = rule?.source === "flagSettings" && rule.ruleContent === undefined;
  return (rule === undefined || ownRule) &&
    (request.runtimeMode === "full-access" || request.runtimeMode === "auto")
    ? null
    : "This needs the user's approval, which this helper cannot ask for. Continue without it.";
}

export function asPromptHelperQuery<
  Options extends Pick<
    ClaudeOptions,
    "allowDangerouslySkipPermissions" | "hooks" | "permissionMode" | "settings"
  >,
>(options: Options): Options {
  return {
    ...options,
    // Launch arguments can ask for bypass, which skips the ask rules.
    permissionMode: "default",
    allowDangerouslySkipPermissions: false,
    hooks: { ...options.hooks, PreToolUse: [{ hooks: [promptHelperToolHook] }] },
    ...(typeof options.settings === "string"
      ? {}
      : { settings: withPromptHelperAskRules(options.settings) }),
  };
}
