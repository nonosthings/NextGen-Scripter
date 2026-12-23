// oxlint-disable effecttsgo/node-builtin-import -- The stub is a plain LM Studio lookalike the agent process connects to.
import * as NodeHttp from "node:http";
import type * as NodeNet from "node:net";

import { assert, describe, it } from "@effect/vitest";
import { ProviderInstanceId, ProviderSessionId, ThreadId } from "@t3tools/contracts";
import * as AcpRegistryRuntimeCoordinator from "@t3tools/provider-acp-registry/server/AcpRegistryRuntimeCoordinator";
import * as AcpRegistrySupport from "@t3tools/provider-acp-registry/server/AcpRegistrySupport";
import { AcpRegistryDriver } from "@t3tools/provider-acp-registry/server/driver";
import { makeAcpRegistryAdapter } from "@t3tools/provider-acp-registry/testing";
import * as AdapterHarness from "@t3tools/provider-testing/adapterHarness";
import { resolveSelfInvocation } from "@t3tools/shared/nodeRuntime";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";

import * as DocumentText from "../provider/DocumentText.ts";

const layer = Layer.mergeAll(
  DocumentText.layer,
  AcpRegistryRuntimeCoordinator.layer,
  AcpRegistrySupport.layerFromHost.pipe(Layer.provide(FetchHttpClient.layer)),
).pipe(Layer.provideMerge(AdapterHarness.testLayer()));

const decodeSettings = Schema.decodeEffect(AcpRegistryDriver.configSchema);

interface ChatRequest {
  readonly model: string;
  readonly stream: boolean;
  readonly messages: ReadonlyArray<{ readonly role: string; readonly content: string }>;
}

/** Answers like LM Studio, one word per event. "hang" never finishes and "crash" fails mid-reply. */
const startStub = Effect.fn("startStub")(function* () {
  const requests: Array<ChatRequest & { readonly authorization: string | undefined }> = [];
  const server = NodeHttp.createServer((request, response) => {
    if (request.url === "/v1/models") {
      response.end(JSON.stringify({ data: [{ id: "qwen3-8b" }, { id: "nextgen-barite-64k-v3" }] }));
      return;
    }
    let body = "";
    request.on("data", (chunk) => (body += chunk));
    request.on("end", () => {
      const chat = JSON.parse(body) as ChatRequest;
      requests.push({ ...chat, authorization: request.headers.authorization });
      const send = (value: unknown) => response.write(`data: ${JSON.stringify(value)}\n\n`);
      const last = chat.messages.at(-1)?.content;
      response.writeHead(200, { "content-type": "text/event-stream" });
      send({ choices: [{ delta: { role: "assistant", content: "Hello " } }] });
      if (last === "hang") return;
      if (last === "crash") {
        send({ error: { message: "Model unloaded" } });
        response.end();
        return;
      }
      send({ choices: [{ delta: { content: "from NextGen" } }] });
      send({ choices: [{ delta: {}, finish_reason: "stop" }] });
      response.end("data: [DONE]\n\n");
    });
  });
  yield* Effect.acquireRelease(
    Effect.callback<void>((resume) => {
      server.listen(0, "127.0.0.1", () => resume(Effect.void));
    }),
    () =>
      Effect.sync(() => {
        server.close();
        server.closeAllConnections();
      }),
  );
  const { port } = server.address() as NodeNet.AddressInfo;
  return { requests, server, baseUrl: `http://127.0.0.1:${port}/v1` };
});

const openNextGen = Effect.fn("openNextGen")(function* (input: {
  readonly baseUrl: string;
  readonly cwd: string;
  readonly nativeThreadId?: string;
}) {
  const path = yield* Path.Path;
  const instanceId = ProviderInstanceId.make("nextgen");
  const adapter = yield* makeAcpRegistryAdapter({
    selfInvocation: yield* resolveSelfInvocation(),
    instanceId,
    settings: yield* decodeSettings({
      source: "local",
      commandPath: process.execPath,
      commandArgs: [
        yield* path.fromFileUrl(new URL("../bin.ts", import.meta.url)),
        "__nextgen-acp",
        path.join(input.cwd, "sessions"),
      ],
    }),
    environment: {
      ...process.env,
      NEXTGEN_BASE_URL: input.baseUrl,
      NEXTGEN_API_KEY: "stub-key",
    },
    continuationRequests: { offer: () => Effect.void },
  });
  const harness = yield* AdapterHarness.open(adapter, {
    threadId: ThreadId.make("thread-nextgen"),
    providerSessionId: ProviderSessionId.make("session-nextgen"),
    modelSelection: { instanceId, model: "default" },
    runtimeMode: "full-access",
    cwd: input.cwd,
    ...(input.nativeThreadId === undefined ? {} : { initialNativeThreadId: input.nativeThreadId }),
  });
  return { harness, thread: yield* harness.ensureThread() };
});

const makeCwd = Effect.gen(function* () {
  return yield* (yield* FileSystem.FileSystem).makeTempDirectoryScoped({ prefix: "t3-nextgen-" });
});

describe("NextGen agent", () => {
  it.live("streams replies, sends only the user's words, and remembers them after a restart", () =>
    Effect.gen(function* () {
      const cwd = yield* makeCwd;
      const stub = yield* startStub();
      const nativeThreadId = yield* Effect.gen(function* () {
        const { harness, thread } = yield* openNextGen({ baseUrl: stub.baseUrl, cwd });
        const { terminal } = yield* thread.turn("Hi there\nWho are you?");
        assert.equal(terminal.status, "completed");
        assert.deepEqual(
          harness
            .turnItems()
            .flatMap((item) => (item.type === "assistant_message" ? [item.text] : [])),
          ["Hello from NextGen"],
        );
        return thread.currentProviderThread().nativeThreadRef?.nativeId;
      }).pipe(Effect.scoped);
      assert.deepEqual(stub.requests[0], {
        model: "nextgen-barite-64k-v3",
        messages: [{ role: "user", content: "Hi there Who are you?" }],
        max_tokens: 1024,
        stream: true,
        authorization: "Bearer stub-key",
      } as never);

      assert.isString(nativeThreadId);
      const { thread } = yield* openNextGen({
        baseUrl: stub.baseUrl,
        cwd,
        nativeThreadId: nativeThreadId!,
      });
      yield* thread.resume();
      assert.equal((yield* thread.turn("Again")).terminal.status, "completed");
      assert.deepEqual(stub.requests[1]?.messages, [
        { role: "user", content: "Hi there Who are you?" },
        { role: "assistant", content: "Hello from NextGen" },
        { role: "user", content: "Again" },
      ]);
    }).pipe(Effect.scoped, Effect.provide(layer)),
  );

  it.live("settles the turn when the reply is stopped, fails, or the server is off", () =>
    Effect.gen(function* () {
      const cwd = yield* makeCwd;
      const stub = yield* startStub();
      const { harness, thread } = yield* openNextGen({ baseUrl: stub.baseUrl, cwd });

      const hanging = yield* thread.startTurn("hang");
      yield* harness.awaitEventOf(
        "turn_item.updated",
        ({ turnItem }) => turnItem.type === "assistant_message",
      );
      yield* hanging.interrupt();
      assert.equal((yield* hanging.awaitTerminal()).status, "interrupted");

      const crashed = (yield* thread.turn("crash")).terminal;
      assert.equal(crashed.status, "failed");
      assert.include(JSON.stringify(crashed), "Model unloaded");

      stub.server.close();
      stub.server.closeAllConnections();
      const offline = (yield* thread.turn("Hi")).terminal;
      assert.equal(offline.status, "failed");
      assert.include(JSON.stringify(offline), "Start the server in LM Studio");
    }).pipe(Effect.scoped, Effect.provide(layer)),
  );
});
