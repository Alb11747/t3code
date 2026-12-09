import { GTProvider, T, getTranslationsSnapshot, msg, useMessages } from "gt-react";
import { describe, expect, it } from "vite-plus/test";

import { render } from "../../test/render";

// The fork's copy is English-only: non-English catalogs stay upstream's and lack the fork's
// keys, so GT must render the English source for a key the loaded catalog lacks.
const translated = msg("Thread");
const forkOnly = msg("Fork-only text no catalog translates");

function Strings() {
  const m = useMessages();
  return (
    <>
      <p>{m(translated)}</p>
      <p>
        <T>Fork-only text no catalog translates</T>
      </p>
      <p>{m(forkOnly)}</p>
    </>
  );
}

describe("a non-English catalog without the fork's keys", () => {
  it("translates the keys it has and shows English for the rest", async () => {
    await getTranslationsSnapshot("fr");
    await using screen = await render(
      <GTProvider locale="fr">
        <Strings />
      </GTProvider>,
    );
    await expect.element(screen.getByText("Fil", { exact: true })).toBeInTheDocument();
    const fallbacks = screen.getByText("Fork-only text no catalog translates");
    await expect.element(fallbacks.first()).toBeInTheDocument();
    expect(fallbacks.elements()).toHaveLength(2);
  });
});
