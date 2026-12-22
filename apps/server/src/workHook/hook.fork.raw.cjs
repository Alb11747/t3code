// oxlint-disable unicorn/require-post-message-target-origin -- Worker thread messages have no target origin.
// Runs the owner's work hook apart from the server's own thread, so a slow or endless function
// cannot stall it. The file stays loaded; the server replaces this worker when the file changes.
const { parentPort, workerData } = require("node:worker_threads");
const { pathToFileURL } = require("node:url");

const loaded = import(pathToFileURL(workerData).href).then((module) => {
  if (typeof module.default !== "function") throw new Error("It exports no default function.");
  return module.default;
});
// Each call reports a failed load; without this one Node would end the thread first.
loaded.catch(() => {});

parentPort.on("message", async ({ id, input }) => {
  try {
    const hook = await loaded;
    parentPort.postMessage({ id, answer: await hook(input) });
  } catch (error) {
    parentPort.postMessage({ id, problem: String(error?.message ?? error) });
  }
});
