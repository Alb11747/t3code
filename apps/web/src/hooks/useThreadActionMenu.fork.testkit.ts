import { expect, it } from "vite-plus/test";
import { useThreadActionMenu } from "./useThreadActionMenu";

export function runUseThreadActionMenuForkSuite({
  createMenu,
  position,
  answerWith,
  shown,
}: {
  createMenu: () => ReturnType<typeof useThreadActionMenu>;
  position: { x: number; y: number };
  answerWith: (...pending: ReadonlyArray<Promise<readonly (readonly unknown[])[]>>) => void;
  shown: () => readonly unknown[];
}) {
  it("drops a menu whose options arrive after it was closed", async () => {
    const answer = Promise.withResolvers<ReadonlyArray<ReadonlyArray<unknown>>>();
    answerWith(answer.promise);
    const menu = createMenu();
    menu.openMenu(position);
    menu.closeMenu();
    answer.resolve([]);
    await answer.promise;
    await Promise.resolve();
    expect(shown()).toEqual([]);
  });

  it("drops an older open whose options arrive after a newer one", async () => {
    const older = Promise.withResolvers<ReadonlyArray<ReadonlyArray<unknown>>>();
    const newer = Promise.withResolvers<ReadonlyArray<ReadonlyArray<unknown>>>();
    answerWith(older.promise, newer.promise);
    createMenu().openMenu(position);
    createMenu().openMenu({ x: 30, y: 40 }, "keyboard");
    newer.resolve([]);
    await expect.poll(shown).toHaveLength(1);
    older.resolve([]);
    await older.promise;
    await Promise.resolve();
    expect(shown()).toEqual([[expect.anything(), { x: 30, y: 40 }, "keyboard"]]);
  });
}
