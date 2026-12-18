// oxlint-disable effecttsgo/node-builtin-import -- Run the shipped shell script against isolated launchers without networking.
import * as NodeChildProcess from "node:child_process";
import * as NodeFSP from "node:fs/promises";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";
import * as HostProcess from "@t3tools/shared/HostProcess";
import { buildRemoteT3RunnerScript } from "../packages/ssh/src/tunnel.ts";
import { expect, it } from "vite-plus/test";

it.skipIf(HostProcess.Platform.defaultValue() !== "linux")(
  "protects a fork launcher and active service independently of cached releases and overrides",
  async () => {
    const root = await NodeFSP.mkdtemp(NodePath.join(NodeOS.tmpdir(), "t3-fork-install-"));
    try {
      const home = NodePath.join(root, "home");
      const bin = NodePath.join(root, "bin");
      const link = NodePath.join(bin, "t3");
      const fork = "1.2.3-nightly.20261217.6360.fork.2";
      const versions = NodePath.join(home, "runtime", "versions");
      const upstream = "1.3.0";
      const install = (version: string) =>
        NodeChildProcess.spawnSync("sh", [NodePath.join(import.meta.dirname, "install.sh")], {
          encoding: "utf8",
          env: {
            ...process.env,
            T3CODE_VERSION: version,
            T3CODE_HOME: home,
            T3CODE_INSTALL_BIN_DIR: bin,
            T3CODE_RELEASE_BASE_URL: "http://127.0.0.1:9",
          },
        });
      for (const version of [fork, upstream]) {
        const dir = NodePath.join(versions, version);
        await NodeFSP.mkdir(dir, { recursive: true });
        await NodeFSP.writeFile(NodePath.join(dir, ".install-complete"), version);
        await NodeFSP.writeFile(NodePath.join(dir, "t3"), `#!/bin/sh\necho "t3 v${version}"\n`, {
          mode: 0o755,
        });
      }
      expect(install(upstream).status).toBe(0);
      expect(install(fork).status).toBe(0);
      const before = await NodeFSP.readFile(link, "utf8");
      expect(install(upstream).stderr).toContain("cannot replace a fork");
      expect(await NodeFSP.readFile(link, "utf8")).toBe(before);
      // No service exists. Both standalone bootstraps must honor the selected launcher,
      // including one outside PATH, without treating a cached fork as the active release.
      const runner = NodePath.join(root, "run-t3.sh");
      await NodeFSP.writeFile(runner, buildRemoteT3RunnerScript({ archiveVersion: upstream }));
      const env = {
        HOME: root,
        PATH: "/bin:/usr/bin",
        T3CODE_HOME: home,
        T3CODE_INSTALL_BIN_DIR: bin,
        T3CODE_RELEASE_BASE_URL: "http://127.0.0.1:9",
      };
      const ssh = NodeChildProcess.spawnSync("sh", [runner, "--version"], {
        env,
        encoding: "utf8",
      });
      expect(ssh.stderr).toContain("Cannot replace a fork launcher");
      const npm = NodePath.join(root, "npm", "bin", "t3.mjs");
      await NodeFSP.mkdir(NodePath.dirname(npm), { recursive: true });
      await NodeFSP.copyFile(NodePath.join(import.meta.dirname, "npm-launcher/t3.mjs"), npm);
      await NodeFSP.writeFile(
        NodePath.join(root, "npm", "package.json"),
        JSON.stringify({ version: upstream }),
      );
      const run = (args: string[]) =>
        NodeChildProcess.spawnSync(process.execPath, [npm, ...args], { env, encoding: "utf8" });
      expect(run(["update", "--allow-downgrade"]).stderr).toContain("separate T3CODE_HOME");
      const clean = NodePath.join(root, "other");
      const cache = NodePath.join(clean, "runtime", "versions", upstream);
      await NodeFSP.mkdir(cache, { recursive: true });
      await NodeFSP.writeFile(NodePath.join(cache, ".install-complete"), upstream);
      await NodeFSP.writeFile(NodePath.join(cache, "t3"), "#!/bin/sh\necho clean\n", {
        mode: 0o755,
      });
      for (const args of [["--base-dir", clean], ["--base-dir=" + clean]]) {
        expect(run(args).stdout.trim()).toBe("clean");
      }
      await NodeFSP.unlink(link);
      const state = NodePath.join(home, "runtime", "service-state.json");
      expect(run(["update"]).stderr).toContain("separate T3CODE_HOME");
      const sshAgain = () =>
        NodeChildProcess.spawnSync("sh", [runner, "--version"], { env, encoding: "utf8" });
      expect(sshAgain().stderr).toContain("cached fork");
      await NodeFSP.writeFile(state, JSON.stringify({ activeVersion: upstream }));
      expect(run(["--version"]).stdout.trim()).toBe("t3 v" + upstream);
      expect(sshAgain().stdout.trim()).toBe("t3 v" + upstream);
      await NodeFSP.writeFile(state, JSON.stringify({ activeVersion: fork }));
      expect(run(["service", "install", "--allow-downgrade"]).stderr).toContain(
        "separate T3CODE_HOME",
      );
      expect(install(upstream).stderr).toContain("cannot replace a fork");
      await NodeFSP.writeFile(state, "{}");
      expect(install(upstream).stderr).toContain("cannot verify");
      await expect(NodeFSP.stat(link)).rejects.toMatchObject({ code: "ENOENT" });
    } finally {
      await NodeFSP.rm(root, { recursive: true, force: true });
    }
  },
);
