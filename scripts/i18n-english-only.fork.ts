// oxlint-disable effecttsgo/node-builtin-import -- A one-shot dev helper; synchronous Node APIs keep it small.
// The fork's copy is English-only: non-English catalogs stay upstream's and lack the fork's keys,
// and GT shows English for a missing key. `gt generate` fills every configured locale with English
// copies, so fork tooling hands gt this config, which lists no locales and only touches en.json.
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

/** Writes the app's gt.config.json without locales to a temporary file and returns its path. */
export function englishOnlyGtConfig(appDir: string): string {
  const config = JSON.parse(NodeFS.readFileSync(NodePath.join(appDir, "gt.config.json"), "utf8"));
  const dir = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t3-gt-"));
  const file = NodePath.join(dir, "gt.config.json");
  NodeFS.writeFileSync(file, JSON.stringify({ ...config, locales: [] }));
  process.on("exit", () => NodeFS.rmSync(dir, { recursive: true, force: true }));
  return file;
}

/** i18n-check's fix hint; upstream's asks for translations, which the fork rule forbids. */
export const englishOnlyFixHint =
  "\nRun `vp run i18n:generate` in the app. Add new keys to en.json only (fork rule: locale catalogs stay upstream's).";
