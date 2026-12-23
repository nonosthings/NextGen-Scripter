import * as NodeRuntime from "@effect/platform-node/NodeRuntime";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { stripT3PromptInstructions } from "@t3tools/provider-core/server/orchestrationInstructions";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as Config from "effect/Config";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Sse from "effect/encoding/Sse";
import * as FileSystem from "effect/FileSystem";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpClientRequest from "effect/http/HttpClientRequest";
import * as HttpClientResponse from "effect/http/HttpClientResponse";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import * as AcpAgent from "effect-acp/agent";
import * as AcpErrors from "effect-acp/errors";
import type * as AcpSchema from "effect-acp/schema";

/** Picks the configured model, or the first NextGen model the server lists, when the turn runs. */
const DEFAULT_MODEL = "default";
/** NextGen's chat template renders the last 6 messages; the rest of the history is never read. */
const MAX_HISTORY_MESSAGES = 6;
/** NextGen trained on 2,048 tokens, and a small model that starts repeating may never stop. */
const MAX_REPLY_TOKENS = 1_024;

const ChatMessage = Schema.Struct({
  role: Schema.Literals(["user", "assistant"]),
  content: Schema.String,
});
type ChatMessage = typeof ChatMessage.Type;

const SavedMessages = Schema.fromJsonString(Schema.Array(ChatMessage));
const encodeMessages = Schema.encodeEffect(SavedMessages);
const decodeMessages = Schema.decodeUnknownEffect(SavedMessages);

const ModelList = Schema.Struct({ data: Schema.Array(Schema.Struct({ id: Schema.String })) });

// LM Studio reports a failure during a stream as `{"error": {...}}` or `{"error": "..."}`.
const ServerError = Schema.Struct({
  error: Schema.Union([Schema.String, Schema.Struct({ message: Schema.String })]),
});
const decodeServerError = Schema.decodeUnknownOption(Schema.fromJsonString(ServerError));
const ChatChunk = Schema.Struct({
  choices: Schema.Array(
    Schema.Struct({
      delta: Schema.optional(
        Schema.Struct({ content: Schema.optional(Schema.NullOr(Schema.String)) }),
      ),
      finish_reason: Schema.optional(Schema.NullOr(Schema.String)),
    }),
  ),
});
const decodeChatChunk = Schema.decodeUnknownOption(Schema.fromJsonString(ChatChunk));

const SESSION_ID = /^[0-9a-f-]{36}$/u;
const INLINE_CONTEXT =
  /^(?:Context handoff|The preceding assistant response)[\s\S]*\n\nUser message:\n/u;

/**
 * The words the user typed. T3 wraps them in instructions about tools and the workspace, which
 * NextGen has no system or tool role for, and which would crowd out the message itself.
 */
function nextGenUserText(prompt: ReadonlyArray<AcpSchema.ContentBlock>): string {
  return prompt
    .flatMap((block) =>
      block.type === "text" ? [stripT3PromptInstructions(String(block.text))] : [],
    )
    .filter((text) => text.trim() !== "")
    .join("\n\n")
    .replace(INLINE_CONTEXT, "")
    .trim();
}

/** NextGen's chat template keeps only the last line of the first user message, so it gets one line. */
function nextGenMessages(history: ReadonlyArray<ChatMessage>): ReadonlyArray<ChatMessage> {
  const recent = history.slice(-MAX_HISTORY_MESSAGES);
  const firstUser = recent.findIndex((message) => message.role === "user");
  return recent.map((message, index) =>
    index === firstUser
      ? { ...message, content: message.content.replace(/\s*\n\s*/gu, " ") }
      : message,
  );
}

const nextGenConfig = Config.all({
  baseUrl: Config.String("NEXTGEN_BASE_URL").pipe(Config.withDefault("http://localhost:1234/v1")),
  model: Config.String("NEXTGEN_MODEL").pipe(Config.withDefault("")),
  apiKey: Config.Redacted("NEXTGEN_API_KEY").pipe(Config.option),
});

interface NextGenSession {
  model: string;
  messages: ReadonlyArray<ChatMessage>;
  cancel: Deferred.Deferred<void> | undefined;
}

/**
 * Chat-only ACP agent for a NextGen model behind an OpenAI-compatible server such as LM Studio.
 * It never reads files, runs commands or calls tools, because the model cannot ask it to.
 */
const runAgent = Effect.fn("NextGenAcpAgent.run")(function* (sessionsDir: string) {
  const agent = yield* AcpAgent.AcpAgent;
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const random = yield* SecureRandom.SecureRandom;
  const config = yield* nextGenConfig;
  const baseUrl = config.baseUrl.trim().replace(/\/+$/u, "");
  const configuredModel = config.model.trim();
  const http = (yield* HttpClient.HttpClient).pipe(
    HttpClient.mapRequest((request) =>
      Option.match(config.apiKey, {
        onNone: () => request,
        onSome: (apiKey) => HttpClientRequest.bearerToken(request, apiKey),
      }),
    ),
  );
  const sessions = new Map<string, NextGenSession>();

  const unreachable = () =>
    AcpErrors.AcpRequestError.internalError(
      `Could not reach the NextGen model server at ${baseUrl}. Start the server in LM Studio, then try again.`,
    );
  const checkStatus = Effect.fnUntraced(function* (
    response: HttpClientResponse.HttpClientResponse,
  ) {
    if (response.status >= 200 && response.status < 300) return response;
    const body = yield* response.text.pipe(Effect.orElseSucceed(() => ""));
    const detail = Option.match(decodeServerError(body), {
      onNone: () => "",
      onSome: ({ error }) => ` ${typeof error === "string" ? error : error.message}`,
    });
    return yield* AcpErrors.AcpRequestError.internalError(
      `The NextGen model server answered with status ${response.status}.${detail}`,
    );
  });

  const listModels = Effect.gen(function* () {
    const response = yield* http.get(`${baseUrl}/models`).pipe(Effect.mapError(unreachable));
    const { data } = yield* checkStatus(response).pipe(
      Effect.flatMap(HttpClientResponse.schemaBodyJson(ModelList)),
      Effect.catchTags({
        HttpClientError: () => Effect.fail(unreachable()),
        SchemaError: () => Effect.fail(unreachable()),
      }),
    );
    // LM Studio lists every downloaded model; the others belong to their own providers.
    const found = data.map(({ id }) => id).filter((id) => /nextgen/iu.test(id));
    return [...new Set(configuredModel === "" ? found : [configuredModel, ...found])];
  });

  const configOptions = Effect.fnUntraced(function* (session: NextGenSession) {
    // An offline server must not hide the provider: the turn reports the problem instead.
    const models = yield* listModels.pipe(
      Effect.timeout("5 seconds"),
      Effect.orElseSucceed(() => (configuredModel === "" ? [] : [configuredModel])),
    );
    if (session.model === DEFAULT_MODEL && models[0] !== undefined) session.model = models[0];
    const listed = models.includes(session.model) ? models : [session.model, ...models];
    return [
      {
        configId: "model",
        name: "Model",
        category: "model",
        type: "select",
        currentValue: session.model,
        options: listed.map((id) => ({
          value: id,
          name: id === DEFAULT_MODEL ? "NextGen" : id,
        })),
      },
    ] satisfies ReadonlyArray<AcpSchema.SessionConfigOption>;
  });

  const requireSession = (sessionId: string) => {
    const session = sessions.get(sessionId);
    return session === undefined
      ? Effect.fail(AcpErrors.AcpRequestError.resourceNotFound(`Unknown session ${sessionId}`))
      : Effect.succeed(session);
  };
  const sessionFile = (sessionId: string) => path.join(sessionsDir, `${sessionId}.json`);

  yield* agent.handleInitialize(() =>
    Effect.succeed({
      protocolVersion: 2,
      info: { name: "nextgen", title: "NextGen", version: "1" },
      capabilities: { session: { delete: {} } },
    }),
  );
  yield* agent.handleCreateSession(() =>
    Effect.gen(function* () {
      const sessionId = yield* random.uuidV4().pipe(Effect.orDie);
      const session: NextGenSession = { model: DEFAULT_MODEL, messages: [], cancel: undefined };
      sessions.set(sessionId, session);
      return { sessionId, configOptions: yield* configOptions(session) };
    }),
  );
  yield* agent.handleResumeSession(({ sessionId }) =>
    Effect.gen(function* () {
      if (!SESSION_ID.test(sessionId)) {
        return yield* AcpErrors.AcpRequestError.resourceNotFound(`Unknown session ${sessionId}`);
      }
      // A session with no finished turn has no file. T3 still shows its own history either way.
      const messages = yield* fs.readFileString(sessionFile(sessionId)).pipe(
        Effect.flatMap(decodeMessages),
        Effect.orElseSucceed(() => []),
      );
      const session: NextGenSession = { model: DEFAULT_MODEL, messages, cancel: undefined };
      sessions.set(sessionId, session);
      return { configOptions: yield* configOptions(session) };
    }),
  );
  yield* agent.handleCloseSession(({ sessionId }) =>
    Effect.gen(function* () {
      const cancel = sessions.get(sessionId)?.cancel;
      if (cancel !== undefined) yield* Deferred.succeed(cancel, undefined);
      sessions.delete(sessionId);
      return {};
    }),
  );
  yield* agent.handleDeleteSession(({ sessionId }) =>
    Effect.gen(function* () {
      sessions.delete(sessionId);
      if (SESSION_ID.test(sessionId)) {
        yield* fs.remove(sessionFile(sessionId), { force: true }).pipe(Effect.ignore);
      }
      return {};
    }),
  );
  yield* agent.handleSetSessionConfigOption((request) =>
    Effect.gen(function* () {
      const session = yield* requireSession(request.sessionId);
      if (request.configId !== "model" || typeof request.value !== "string") {
        return yield* AcpErrors.AcpRequestError.invalidParams("NextGen only has a model option.");
      }
      session.model = request.value;
      return { configOptions: yield* configOptions(session) };
    }),
  );
  yield* agent.handleCancel(({ sessionId }) => {
    const cancel = sessions.get(sessionId)?.cancel;
    return cancel === undefined ? Effect.void : Deferred.succeed(cancel, undefined);
  });

  const resolveModel = Effect.fnUntraced(function* (session: NextGenSession) {
    if (session.model !== DEFAULT_MODEL) return session.model;
    const model = (yield* listModels)[0];
    if (model !== undefined) return model;
    return yield* AcpErrors.AcpRequestError.internalError(
      `The server at ${baseUrl} lists no NextGen model. Add it in LM Studio, or set NEXTGEN_MODEL to its name.`,
    );
  });

  yield* agent.handlePrompt((request) =>
    Effect.gen(function* () {
      const { sessionId } = request;
      const session = yield* requireSession(sessionId);
      const text = nextGenUserText(request.prompt);
      if (text === "") {
        return yield* AcpErrors.AcpRequestError.invalidParams("NextGen only reads text messages.");
      }
      const cancel = yield* Deferred.make<void>();
      session.cancel = cancel;
      const update = (value: AcpSchema.SessionNotification["update"]) =>
        agent.client.sessionUpdate({ sessionId, update: value });
      const messageId = yield* random.uuidV4().pipe(Effect.orDie);
      const history = [...session.messages, { role: "user", content: text } as const];
      yield* update({
        sessionUpdate: "user_message",
        messageId: `${messageId}-user`,
        content: request.prompt,
      });
      yield* update({ sessionUpdate: "state_update", state: "running" });

      let reply = "";
      let finishReason: string | undefined;
      const streamReply = Effect.gen(function* () {
        const model = yield* resolveModel(session);
        const response = yield* HttpClientRequest.post(`${baseUrl}/chat/completions`).pipe(
          HttpClientRequest.bodyJsonUnsafe({
            model,
            messages: nextGenMessages(history),
            max_tokens: MAX_REPLY_TOKENS,
            stream: true,
          }),
          http.execute,
          Effect.mapError(unreachable),
          Effect.flatMap(checkStatus),
        );
        yield* response.stream.pipe(
          Stream.decodeText,
          Stream.pipeThroughChannel(Sse.decode()),
          Stream.mapError(() =>
            AcpErrors.AcpRequestError.internalError(
              "The connection to the NextGen model server broke during the reply.",
            ),
          ),
          Stream.takeWhile(({ data }) => data !== "[DONE]"),
          Stream.runForEach(({ data }) =>
            Effect.gen(function* () {
              const failure = decodeServerError(data);
              if (Option.isSome(failure)) {
                const { error } = failure.value;
                return yield* AcpErrors.AcpRequestError.internalError(
                  `The NextGen model server failed: ${typeof error === "string" ? error : error.message}`,
                );
              }
              const choice = Option.getOrUndefined(decodeChatChunk(data))?.choices[0];
              finishReason = choice?.finish_reason ?? finishReason;
              const content = choice?.delta?.content;
              if (content === undefined || content === null || content === "") return;
              reply += content;
              yield* update({
                sessionUpdate: "agent_message_chunk",
                messageId,
                content: { type: "text", text: content },
              });
            }),
          ),
        );
        if (finishReason === undefined) {
          return yield* AcpErrors.AcpRequestError.internalError(
            "The NextGen model server ended the reply early.",
          );
        }
        return finishReason === "length" ? ("max_tokens" as const) : ("end_turn" as const);
      });
      const stopReason = yield* Effect.raceFirst(
        streamReply,
        Deferred.await(cancel).pipe(Effect.as("cancelled" as const)),
      ).pipe(Effect.ensuring(Effect.sync(() => (session.cancel = undefined))));

      if (reply !== "") {
        session.messages = [...history, { role: "assistant", content: reply } as const].slice(
          -MAX_HISTORY_MESSAGES,
        );
        // Losing the copy only costs the model its memory after a restart, never the reply.
        yield* fs.makeDirectory(sessionsDir, { recursive: true, mode: 0o700 }).pipe(
          Effect.andThen(encodeMessages(session.messages)),
          Effect.flatMap((saved) =>
            fs.writeFileString(sessionFile(sessionId), saved, { mode: 0o600 }),
          ),
          Effect.ignore,
        );
      }
      yield* update({ sessionUpdate: "state_update", state: "idle", stopReason });
      return {};
    }),
  );

  // Ends with stdin, so the agent never outlives the server that started it.
  yield* Stream.runDrain(agent.raw.notifications);
});

export function runNextGenAcpAgent(sessionsDir: string): void {
  runAgent(sessionsDir).pipe(
    Effect.provide(
      Layer.mergeAll(
        AcpAgent.layerStdio().pipe(Layer.provideMerge(NodeServices.layer)),
        NodeCrypto.layer,
        FetchHttpClient.layer,
      ),
    ),
    // stdout carries the protocol, so errors must not be logged there.
    NodeRuntime.runMain({ disableErrorReporting: true }),
  );
}
