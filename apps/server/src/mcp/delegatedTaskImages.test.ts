import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, it } from "@effect/vitest";
import {
  CommandId,
  EnvironmentId,
  MessageId,
  NodeId,
  RunId,
  ThreadId,
} from "@t3tools/contracts/baseSchemas";
import type { ChatAttachment } from "@t3tools/contracts/chatAttachment";
import type { OrchestrationV2ServerCommand } from "@t3tools/contracts/orchestrationV2";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";

import * as McpToolkitSupport from "../../testkit/McpToolkitSupport.ts";
import { resolveAttachmentPath } from "../attachmentStore.ts";
import * as ServerConfig from "../config.ts";
import { CodexProviderCapabilities } from "../orchestration-v2/Adapters/CodexAdapterSupport.ts";
import * as Orchestrator from "../orchestration-v2/Orchestrator.ts";
import * as ProviderAdapterRegistry from "../orchestration-v2/ProviderAdapterRegistry.ts";
import * as ThreadManagementService from "../orchestration-v2/ThreadManagementService.ts";
import * as ProviderRegistryMock from "../provider/testUtils/providerRegistryMock.ts";
import type { McpInvocationScope } from "./McpInvocationContext.ts";
import { idleThreadProjection, liveThreadShell } from "./McpToolAccess.testkit.ts";
import * as OrchestratorMcpService from "./OrchestratorMcpService.ts";
import * as DelegatedTaskImages from "./delegatedTaskImages.ts";

const parentThreadId = ThreadId.make("thread:images-parent");
const instanceId = ProviderInstanceId.make("codex");
const driver = ProviderDriverKind.make("codex");
const model = "gpt-5.4";

const scope: McpInvocationScope = {
  environmentId: EnvironmentId.make("environment:images"),
  requestNamespace: "provider-session:images",
  thread: {
    threadId: parentThreadId,
    providerSessionId: "provider-session:images",
    providerInstanceId: instanceId,
  },
  client: undefined,
  capabilities: new Set(["orchestration"]),
  issuedAt: 1,
};

const idleParent = idleThreadProjection(liveThreadShell(parentThreadId));
const parent = {
  ...idleParent,
  thread: { ...idleParent.thread, modelSelection: { instanceId, model } },
  runs: [
    {
      id: RunId.make("run:images-parent"),
      threadId: parentThreadId,
      ordinal: 1,
      providerInstanceId: instanceId,
      modelSelection: { instanceId, model },
      providerThreadId: null,
      userMessageId: MessageId.make("message:images-parent"),
      rootNodeId: NodeId.make("node:images-parent"),
      activeAttemptId: null,
      status: "running" as const,
      requestedAt: DateTime.makeUnsafe(0),
      startedAt: null,
      completedAt: null,
      checkpointId: null,
      contextHandoffId: null,
    },
  ],
};

const writeImage = Effect.fn("test.writeImage")(function* (name: string) {
  const fileSystem = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const source = path.join(yield* fileSystem.makeTempDirectoryScoped(), name);
  yield* fileSystem.writeFile(source, new Uint8Array([137, 80, 78, 71]));
  return source;
});

const layerStage = ServerConfig.layerTest(process.cwd(), { prefix: "t3-task-images-" }).pipe(
  Layer.provideMerge(NodeServices.layer),
);

it.effect.each([
  { name: "a relative path", file: "screen.png", relative: true },
  { name: "an unsupported type", file: "notes.txt", relative: false },
  { name: "a missing file", file: "missing.png", relative: false },
])("delegate_task images refuse $name", ({ file, relative }) =>
  Effect.gen(function* () {
    const path = yield* Path.Path;
    const written = yield* writeImage(file === "missing.png" ? "other.png" : file);
    const source = relative ? file : path.join(path.dirname(written), file);
    const stage = yield* DelegatedTaskImages.makeStage;
    const error = yield* stage(CommandId.make("command:images"), [source]).pipe(Effect.flip);
    assert.equal(error.code, "invalid_request");
  }).pipe(Effect.scoped, Effect.provide(layerStage)),
);

it.layer(
  McpToolkitSupport.makeMcpTestBaseLayer({ prefix: "t3-task-images-", name: "task-images" }).pipe(
    Layer.provideMerge(NodeServices.layer),
  ),
)("delegate_task images", (it) => {
  it.effect.each([
    { name: "deletes them when the command was refused", accepted: false },
    { name: "keeps them when the command was accepted", accepted: true },
  ])("copies images into the child command, and $name", ({ accepted }) =>
    Effect.gen(function* () {
      const fileSystem = yield* FileSystem.FileSystem;
      const { attachmentsDir } = yield* ServerConfig.ServerConfig;
      const source = yield* writeImage("Screen Shot.PNG");
      const stored = (attachment: ChatAttachment) =>
        fileSystem.exists(resolveAttachmentPath({ attachmentsDir, attachment })!);
      let attachments: ReadonlyArray<ChatAttachment> = [];

      const dispatch = (command: OrchestrationV2ServerCommand) =>
        Effect.gen(function* () {
          assert.equal(command.type, "delegated_task.request");
          if (command.type === "delegated_task.request") attachments = command.attachments ?? [];
          for (const attachment of attachments) {
            assert.isTrue(yield* stored(attachment).pipe(Effect.orDie));
          }
          return yield* new Orchestrator.OrchestratorDispatchError({
            commandId: command.commandId,
            commandType: command.type,
            cause: new Error("dispatch failed"),
          });
        });
      const layerThreads = Layer.effect(
        ThreadManagementService.ThreadManagementService,
        Effect.map(ThreadManagementService.ThreadManagementService, (real) =>
          ThreadManagementService.ThreadManagementService.of({
            ...real,
            hasReceipt: () => Effect.sync(() => accepted && attachments.length > 0),
            getThreadRecords: () => Effect.succeed(parent),
            isProviderInstanceEnabledForProject: () => Effect.succeed(true),
            assertProviderInstanceEnabled: () => Effect.void,
            dispatch,
          }),
        ),
      );
      const layerService = OrchestratorMcpService.layer.pipe(
        Layer.provide(layerThreads),
        Layer.provide(
          ProviderRegistryMock.layer([
            {
              instanceId,
              driver,
              enabled: true,
              installed: true,
              version: "test",
              status: "ready",
              auth: { status: "authenticated" },
              checkedAt: "2026-01-01T00:00:00.000Z",
              models: [{ slug: model, name: model, isCustom: false, capabilities: null }],
              slashCommands: [],
              skills: [],
            },
          ]),
        ),
        Layer.provide(
          ProviderAdapterRegistry.layerFromAdapters([
            {
              instanceId,
              driver,
              getCapabilities: () => Effect.succeed(CodexProviderCapabilities),
              planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" }),
              openSession: () => Effect.die("No provider process needed in this test."),
            },
          ]),
        ),
      );

      yield* Effect.gen(function* () {
        const service = yield* OrchestratorMcpService.OrchestratorMcpService;
        yield* service
          .delegateTask(scope, {
            task: "Describe the screenshot.",
            images: [source],
            clientRequestId: `images-${accepted}`,
          })
          .pipe(Effect.flip);
      }).pipe(Effect.provide(layerService));

      assert.equal(attachments.length, 1);
      assert.deepInclude(attachments[0], {
        type: "image",
        name: "Screen Shot.PNG",
        mimeType: "image/png",
        sizeBytes: 4,
      });
      assert.equal(yield* stored(attachments[0]!), accepted);
    }).pipe(Effect.scoped),
  );
});
