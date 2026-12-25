import type * as Scope from "effect/Scope";
import { AssetPreviewTypeValidationError } from "@t3tools/contracts/assets";
import { ThreadId } from "@t3tools/contracts/baseSchemas";
import { expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import * as HttpServerResponse from "effect/http/HttpServerResponse";
import { assetFileResponse } from "../http.ts";
import { ASSET_ROUTE_PREFIX, issueAssetUrl, resolveAsset } from "./AssetAccess.ts";

export function runAssetAccessForkSuite<E>({
  layerTest,
}: {
  layerTest: Layer.Layer<
    Exclude<
      | Effect.Services<ReturnType<typeof issueAssetUrl>>
      | Effect.Services<ReturnType<typeof resolveAsset>>
      | Effect.Services<ReturnType<typeof assetFileResponse>>
      | FileSystem.FileSystem
      | Path.Path,
      Scope.Scope
    >,
    E
  >;
}) {
  it.effect(
    "rejects unsupported previews but streams exact host file downloads outside the workspace",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const root = yield* fs.makeTempDirectoryScoped({ prefix: "t3-download-root-" });
        const outside = yield* fs.makeTempDirectoryScoped({ prefix: "t3-download-outside-" });
        for (const [name, mimeType] of [
          ["archive.zip", "application/octet-stream"],
          ["notes.md", "application/octet-stream"],
          ["report.html", "application/octet-stream"],
          ["file.unknown-extension", "application/octet-stream"],
        ] as const) {
          const filePath = path.join(outside, name);
          yield* fs.writeFileString(filePath, "download bytes");
          const resource = {
            _tag: "media-file" as const,
            threadId: ThreadId.make("thread-1"),
            path: filePath,
          };
          if (name === "file.unknown-extension") {
            expect(
              yield* issueAssetUrl({ resource, workspaceRoot: root }).pipe(Effect.flip),
            ).toBeInstanceOf(AssetPreviewTypeValidationError);
          }
          const result = yield* issueAssetUrl({
            resource: { ...resource, disposition: "attachment" },
            workspaceRoot: root,
          });
          const suffix = result.relativeUrl.slice(`${ASSET_ROUTE_PREFIX}/`.length);
          const separator = suffix.indexOf("/");
          const token = suffix.slice(0, separator);
          const requestPath = suffix.slice(separator + 1);
          const asset = yield* resolveAsset(token, requestPath);
          if (asset?.kind !== "file") return yield* Effect.die("Expected a downloadable host file");
          expect(asset).toMatchObject({
            download: true,
            fileName: name,
            path: yield* fs.realPath(filePath),
          });
          const response = HttpServerResponse.toWeb(yield* assetFileResponse(asset));
          expect(response.headers.get("content-disposition")).toBe(
            `attachment; filename="${name}"`,
          );
          expect(response.headers.get("content-type")).toBe(mimeType);
          expect(yield* Effect.promise(() => response.text())).toBe("download bytes");
          expect(yield* resolveAsset(token, "sibling.zip")).toBeNull();
          expect(yield* resolveAsset(token, `../${name}`)).toBeNull();
          const [payload, signature] = token.split(".");
          const codec = Schema.fromJsonString(Schema.Record(Schema.String, Schema.Unknown));
          const claims = yield* Schema.decodeEffect(codec)(
            Buffer.from(payload!, "base64url").toString("utf8"),
          );

          const tampered = Buffer.from(
            yield* Schema.encodeEffect(codec)({ ...claims, download: false }),
          ).toString("base64url");
          expect(yield* resolveAsset(`${tampered}.${signature}`, requestPath)).toBeNull();
          // A replacement at the same path must not inherit the old file's capability.
          yield* fs.rename(filePath, `${filePath}.old`);
          yield* fs.writeFileString(filePath, "replacement");
          expect(yield* resolveAsset(token, requestPath)).toBeNull();
        }
      }).pipe(Effect.provide(layerTest)),
  );

  it.effect("rejects directories and missing files when minting downloads", () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const root = yield* fs.makeTempDirectoryScoped({ prefix: "t3-download-invalid-" });
      for (const filePath of [root, path.join(root, "missing.zip")]) {
        const error = yield* issueAssetUrl({
          resource: {
            _tag: "media-file",
            threadId: ThreadId.make("thread-1"),
            path: filePath,
            disposition: "attachment",
          },
        }).pipe(Effect.flip);
        expect(error._tag).toBe("AssetWorkspaceAssetNotFoundError");
      }
    }).pipe(Effect.provide(layerTest)),
  );
}
