import type { CommandId } from "@t3tools/contracts/baseSchemas";
import {
  ChatAttachmentId,
  PROVIDER_SEND_TURN_MAX_IMAGE_BYTES,
  type ChatAttachment,
} from "@t3tools/contracts/chatAttachment";
import { OrchestratorMcpFailure } from "@t3tools/contracts/orchestratorMcp";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";

import { createAttachmentId, resolveAttachmentPath } from "../attachmentStore.ts";
import * as ServerConfig from "../config.ts";
import {
  releaseClaimedAttachments,
  validateAttachmentLimits,
} from "../orchestration-v2/AttachmentClaims.ts";

const IMAGE_MIME_TYPE_BY_EXTENSION: Readonly<Record<string, string>> = {
  ".gif": "image/gif",
  ".jpeg": "image/jpeg",
  ".jpg": "image/jpeg",
  ".png": "image/png",
  ".webp": "image/webp",
};

export type Requirements = FileSystem.FileSystem | Path.Path | ServerConfig.ServerConfig;

const invalid = (message: string) =>
  new OrchestratorMcpFailure({ code: "invalid_request", message });

export const remoteRefusal = Effect.fail(
  invalid(
    "`images` works for local tasks only. Send them to the child thread with `t3_thread_send_attachments`.",
  ),
);

/** `delegate_task` images: checks every path, then copies them into the child thread's attachments. */
export const makeStage = Effect.gen(function* () {
  const fileSystem = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const { attachmentsDir } = yield* ServerConfig.ServerConfig;

  const inspect = Effect.fn("DelegatedTaskImages.inspect")(function* (source: string) {
    if (!path.isAbsolute(source)) {
      return yield* invalid(`Image path must be absolute: ${source}`);
    }
    const extension = path.extname(source).toLowerCase();
    const mimeType = IMAGE_MIME_TYPE_BY_EXTENSION[extension];
    if (mimeType === undefined) {
      return yield* invalid(`Unsupported image type: ${source}. Use PNG, JPEG, GIF or WebP.`);
    }
    const info = yield* fileSystem
      .stat(source)
      .pipe(Effect.mapError(() => invalid(`Image not found: ${source}`)));
    const sizeBytes = Number(info.size);
    if (info.type !== "File" || sizeBytes === 0 || sizeBytes > PROVIDER_SEND_TURN_MAX_IMAGE_BYTES) {
      return yield* invalid(`Image must be a non-empty file of at most 10 MiB: ${source}`);
    }
    return { source, extension, mimeType, sizeBytes, name: path.basename(source) };
  });

  return Effect.fn("DelegatedTaskImages.stage")(function* (
    commandId: CommandId,
    paths: ReadonlyArray<string> | undefined,
  ) {
    if (paths === undefined) return undefined;
    const images = yield* Effect.forEach(paths, inspect);
    const childThreadId = IdAllocator.derive.delegatedTaskThread({ commandId });
    const copied: Array<string> = [];
    const release = Effect.suspend(() => releaseClaimedAttachments(copied)).pipe(
      Effect.provideService(FileSystem.FileSystem, fileSystem),
    );
    const copy = Effect.fn("DelegatedTaskImages.copy")(function* (image: (typeof images)[number]) {
      const id = createAttachmentId(childThreadId, image.extension);
      if (id === null) return yield* invalid(`Unable to store image ${image.name} for the task.`);
      const attachment: ChatAttachment = {
        type: "image",
        id: ChatAttachmentId.make(id),
        name: image.name,
        mimeType: image.mimeType,
        sizeBytes: image.sizeBytes,
      };
      const destination = resolveAttachmentPath({ attachmentsDir, attachment });
      if (destination === null) {
        return yield* invalid(`Unable to store image ${image.name} for the task.`);
      }
      copied.push(destination);
      yield* fileSystem.makeDirectory(path.dirname(destination), { recursive: true }).pipe(
        Effect.andThen(fileSystem.copyFile(image.source, destination)),
        Effect.mapError(() => invalid(`Unable to copy image ${image.source}.`)),
      );
      return attachment;
    });
    const attachments = yield* Effect.forEach(images, copy).pipe(
      Effect.tap((staged) =>
        validateAttachmentLimits(staged).pipe(Effect.mapError((error) => invalid(error.message))),
      ),
      Effect.onError(() => release),
    );
    return {
      attachments,
      /** Deletes the copies after a failed dispatch, unless the command was accepted after all. */
      releaseUnless: <E>(accepted: Effect.Effect<boolean, E>) =>
        accepted.pipe(
          Effect.flatMap((kept) => (kept ? Effect.void : release)),
          Effect.ignore,
        ),
    };
  });
});
