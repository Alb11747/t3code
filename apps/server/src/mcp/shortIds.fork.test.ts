import { describe, expect, it } from "@effect/vitest";

import { ambiguousMessage, findNearMiss, nearMissHint, resolveShortId } from "./shortIds.fork.ts";

const project = { id: "project:4f1c2a9e-7b3d-4c21-9a55-0d1e2f3a4b5c" };
const twinA = { id: "run:abcdef12-1111-4111-8111-111111111111" };
const twinB = { id: "run:abcdef12-2222-4222-8222-222222222222" };
const box = { id: "environment-box-7c3e", label: "Box" };

describe("resolveShortId", () => {
  it("prefers an exact ID, then a unique prefix of the trailing token", () => {
    expect(resolveShortId(project.id, [project])).toEqual({ type: "exact", candidate: project });
    expect(resolveShortId("4F1C2A9E", [project, twinA])).toEqual({
      type: "unique",
      candidate: project,
    });
    expect(resolveShortId("4f1c2a9e-7b3d-4c21-9a55-0d1e2f3a4b5c", [project])).toEqual({
      type: "unique",
      candidate: project,
    });
  });

  it("needs eight hex digits and never matches fuzzily", () => {
    expect(resolveShortId("4f1c2a9", [project])).toEqual({ type: "none" });
    expect(resolveShortId("4f1c2a9f", [project])).toEqual({ type: "none" });
  });

  it("returns every candidate of an ambiguous prefix", () => {
    expect(resolveShortId("abcdef12", [twinA, twinB, project])).toEqual({
      type: "ambiguous",
      candidates: [twinA, twinB],
    });
  });

  it("takes a label, case-insensitively, only where one is given", () => {
    expect(resolveShortId("box", [box, project])).toEqual({ type: "unique", candidate: box });
    expect(resolveShortId("Box", [box, { id: "environment-2", label: "box" }]).type).toBe(
      "ambiguous",
    );
  });
});

describe("findNearMiss", () => {
  it("suggests the one ID within a few edits, whole or as a short ID", () => {
    expect(findNearMiss(project.id.replace("4f1c", "4f1d"), [project, twinA])).toBe(project);
    expect(findNearMiss("4f1c2b9e7b", [project, twinA])).toBe(project);
    expect(findNearMiss("Boxx", [box])).toBe(box);
  });

  it("stays quiet when nothing is close or more than one ID is", () => {
    expect(findNearMiss("0123456789", [project])).toBeUndefined();
    expect(findNearMiss("abcdef13", [twinA, twinB])).toBeUndefined();
    // A short ID that resolves is never its own near miss.
    expect(findNearMiss("abcdef12", [twinA])).toBeUndefined();
    // Two-letter inputs allow no edits at all.
    expect(findNearMiss("Bo", [box])).toBeUndefined();
  });
});

describe("messages", () => {
  it("lists ambiguous candidates and caps the list", () => {
    const many = Array.from({ length: 12 }, (_, i) => ({ id: `task:abcdef12-${i}` }));
    const message = ambiguousMessage("abcdef12", "task", many);
    expect(message).toContain("matches more than one task");
    expect(message).toContain("- `task:abcdef12-9`");
    expect(message).not.toContain("task:abcdef12-10`");
    expect(message).toContain("(more not listed)");
  });

  it("names a suggestion's title and archived state", () => {
    expect(nearMissHint({ id: "thread:1", title: "Fix CI", archived: true })).toBe(
      ' Did you mean `thread:1` ("Fix CI", archived)?',
    );
  });
});
