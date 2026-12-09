#!/usr/bin/env node
// Git merge driver (%O %A %B) for the GT source catalogs apps/*/src/i18n/translations/en.json,
// which sync-upstream.sh registers. Catalogs are flat key maps, so merging per key instead of by
// line means fork-only keys never conflict with upstream's appends. Files that are not flat
// catalogs fall back to git's line merge. Rules: fork/README.md#translation-catalogs.
const { spawnSync } = require("node:child_process");
const { readFileSync, writeFileSync } = require("node:fs");

// Same entry split as scripts/i18n-generate.fork.ts: a top-level entry starts at a
// two-space-indented key and runs (multi-line JSX entries) until the next one. Entry text is
// kept verbatim so the output matches the generator's formatting.
function entries(text) {
  if (text.trim() === "") return new Map();
  const result = new Map();
  const body = text.slice(text.indexOf("{") + 1, text.lastIndexOf("}"));
  for (const chunk of body.split(/\n(?= {2}")/)) {
    const entry = chunk.replace(/^\n/, "").replace(/,?\s*$/, "");
    if (entry === "") continue;
    const key = /^ {2}"([^"]+)":/.exec(entry)?.[1];
    if (key === undefined || result.has(key)) return undefined;
    result.set(key, entry);
  }
  // Only trust the split when it reproduces exactly what JSON sees.
  try {
    const parsed = JSON.parse(text);
    const fromEntries = JSON.parse(`{${[...result.values()].join(",")}}`);
    return JSON.stringify(parsed) === JSON.stringify(fromEntries) ? result : undefined;
  } catch {
    return undefined;
  }
}

const value = (entry) => JSON.stringify(Object.values(JSON.parse(`{${entry}}`))[0]);

function merge(baseText, oursText, theirsText) {
  const base = entries(baseText);
  const ours = entries(oursText);
  const theirs = entries(theirsText);
  if (base === undefined || ours === undefined || theirs === undefined) return undefined;
  // Upstream's order, then fork-only keys. Upstream wins a key both sides changed.
  const merged = [];
  const unchanged = (entry, baseEntry) =>
    baseEntry !== undefined && value(entry) === value(baseEntry);
  // A three-way merge per key: a deletion on one side wins unless the other side changed the key.
  for (const [key, entry] of theirs) {
    const oursEntry = ours.get(key);
    const upstreamUnchanged = unchanged(entry, base.get(key));
    if (oursEntry === undefined && upstreamUnchanged) continue;
    merged.push(upstreamUnchanged ? oursEntry : entry);
  }
  for (const [key, entry] of ours) {
    if (!theirs.has(key) && !unchanged(entry, base.get(key))) merged.push(entry);
  }
  return `{\n${merged.join(",\n")}\n}\n`;
}

if (require.main === module) {
  const [basePath, oursPath, theirsPath] = process.argv.slice(2);
  if (theirsPath === undefined) {
    console.error("Usage: i18n-catalog-merge.cjs <base> <ours> <theirs>");
    process.exit(2);
  }
  const read = (file) => readFileSync(file, "utf8");
  const result = merge(read(basePath), read(oursPath), read(theirsPath));
  if (result === undefined) {
    const lineMerge = spawnSync("git", ["merge-file", oursPath, basePath, theirsPath], {
      stdio: "inherit",
    });
    process.exit(lineMerge.status === 0 ? 0 : 1);
  }
  writeFileSync(oursPath, result);
}

module.exports = { merge };
