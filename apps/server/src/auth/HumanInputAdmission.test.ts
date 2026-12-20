import * as NodePlatformCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import {
  AuthAdministrativeClientScopes,
  AuthOrchestrationReadScope,
  type AuthClientMetadata,
  CommandId,
  EnvironmentHttpApi,
  EnvironmentId,
  MessageId,
  ORCHESTRATION_V2_WS_METHODS,
  type OrchestrationV2Command,
  ThreadId,
  WS_METHODS,
  WsRpcGroup,
} from "@t3tools/contracts";
import { expect, it } from "@effect/vitest";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Logger from "effect/Logger";
import * as Etag from "effect/http/Etag";
import * as HttpPlatform from "effect/http/HttpPlatform";
import * as HttpRouter from "effect/http/HttpRouter";
import * as HttpApi from "effect/http-api/HttpApi";
import * as HttpApiBuilder from "effect/http-api/HttpApiBuilder";
import * as RpcTest from "effect/rpc/RpcTest";
import * as TestClock from "effect/testing/TestClock";

import * as ServerConfig from "../config.ts";
import * as ServerEnvironment from "../environment/ServerEnvironment.ts";
import { withCreationProvenance } from "../orchestration-v2/ThreadManagementService.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as ManagedPolicy from "../policy/ManagedPolicy.ts";
import * as EnvironmentAuth from "./EnvironmentAuth.ts";
import * as AuthHttp from "./http.ts";
import * as RpcAuthorization from "./RpcAuthorization.ts";
import { RPC_REQUIRED_SCOPES } from "./RpcAuthorization.ts";
import * as ServerSecretStore from "./ServerSecretStore.ts";
import * as SessionStore from "./SessionStore.ts";

class AuthRoutesApi extends HttpApi.make("environment").add(EnvironmentHttpApi.groups.auth) {}

/** The real auth HTTP routes, served by the test's own auth service, logging into `logs`. */
const authRoutes = (logs: Array<string>) =>
  Effect.gen(function* () {
    const routes = HttpApiBuilder.layer(AuthRoutesApi).pipe(
      Layer.provide(AuthHttp.layer),
      Layer.provide(AuthHttp.layerAuthenticatedAuth),
      Layer.provide(
        Layer.mergeAll(
          Layer.succeed(EnvironmentAuth.EnvironmentAuth, yield* EnvironmentAuth.EnvironmentAuth),
          Layer.succeed(SessionStore.SessionStore, yield* SessionStore.SessionStore),
        ),
      ),
      Layer.provideMerge(
        HttpPlatform.layer.pipe(
          Layer.provideMerge(Layer.mergeAll(NodeServices.layer, NodePlatformCrypto.layer)),
          Layer.provideMerge(Etag.layerWeak),
        ),
      ),
      Layer.merge(
        Logger.layer([Logger.make((entry) => logs.push(Logger.formatLogFmt.log(entry)))]),
      ),
    );
    return yield* Effect.acquireRelease(
      Effect.sync(() => HttpRouter.toWebHandler(routes, { disableLogger: true })),
      (web) => Effect.promise(() => web.dispose()),
    );
  });

const postAuth = (path: string, token: string, body: unknown) =>
  new Request(`http://127.0.0.1${path}`, {
    method: "POST",
    headers: { "content-type": "application/json", authorization: `Bearer ${token}` },
    body: JSON.stringify(body),
  });

const pairClientGroup = WsRpcGroup.omit(
  ...[...WsRpcGroup.requests.keys()].filter(
    (
      tag,
    ): tag is Exclude<keyof typeof RPC_REQUIRED_SCOPES, typeof WS_METHODS.peerLinksPairClient> =>
      tag !== WS_METHODS.peerLinksPairClient,
  ),
);

const DESKTOP_TOKEN = "desktop-bootstrap-token";
// The same bytes travel every path; nothing on any path reads them.
const NOTE = "Local T3 server: http://127.0.0.1:3773/ws?wsTicket=example";

const layerEnvironmentAuth = EnvironmentAuth.layer.pipe(
  Layer.provide(ManagedPolicy.layerTest()),
  Layer.provideMerge(SqlitePersistence.layerMemory),
  Layer.provideMerge(ServerSecretStore.layer),
  Layer.provide(ServerEnvironment.layerIdentity),
  Layer.provide(
    Layer.effect(
      ServerConfig.ServerConfig,
      Effect.map(ServerConfig.ServerConfig, (config) => ({
        ...config,
        desktopBootstrapToken: DESKTOP_TOKEN,
      })),
    ).pipe(
      Layer.provide(ServerConfig.layerTest(process.cwd(), { prefix: "t3-human-input-test-" })),
    ),
  ),
);

const bearer = (token: string) =>
  ({ cookies: {}, headers: { authorization: `Bearer ${token}` } }) as unknown as Parameters<
    EnvironmentAuth.EnvironmentAuth["Service"]["authenticateHttpRequest"]
  >[0];

const desktopMetadata = { deviceType: "desktop" as const, os: "macOS", browser: "Electron" };

const dispatchGroup = WsRpcGroup.omit(
  ...[...WsRpcGroup.requests.keys()].filter(
    (
      tag,
    ): tag is Exclude<
      keyof typeof RPC_REQUIRED_SCOPES,
      typeof ORCHESTRATION_V2_WS_METHODS.dispatchCommand
    > => tag !== ORCHESTRATION_V2_WS_METHODS.dispatchCommand,
  ),
);

const message = (id: string): OrchestrationV2Command => ({
  type: "message.dispatch",
  createdBy: "user",
  creationSource: "web",
  commandId: CommandId.make(id),
  threadId: ThreadId.make("thread"),
  messageId: MessageId.make(id),
  text: NOTE,
  attachments: [],
  dispatchMode: { type: "start_immediately" },
});

const handoff = (id: string): OrchestrationV2Command =>
  ({
    type: "delegated_task.request",
    commandId: CommandId.make(id),
    parentThreadId: ThreadId.make("thread"),
    task: NOTE,
    createdBy: "agent",
    creationSource: "mcp",
  }) as unknown as OrchestrationV2Command;

const noteText = (command: OrchestrationV2Command) =>
  command.type === "message.dispatch"
    ? command.text
    : command.type === "delegated_task.request"
      ? command.task
      : undefined;

it.layer(Layer.mergeAll(NodeServices.layer, NodePlatformCrypto.layer))(
  "human input admission",
  (it) => {
    it.effect("gives human provenance only to the app, refusing a raw session once", () => {
      const logs: Array<string> = [];
      return Effect.gen(function* () {
        const auth = yield* EnvironmentAuth.EnvironmentAuth;
        const arrived: Array<{ readonly id: string; readonly text?: string; readonly by: string }> =
          [];
        const land = (command: OrchestrationV2Command) => {
          arrived.push({
            id: command.commandId,
            by: "createdBy" in command ? String(command.createdBy) : "none",
            ...(noteText(command) === undefined ? {} : { text: noteText(command)! }),
          });
        };
        // As ws.ts does, whatever passes the WebSocket middleware is stamped as the user's.
        const wsHandler = dispatchGroup.toLayerHandler(
          ORCHESTRATION_V2_WS_METHODS.dispatchCommand,
          (command) =>
            Effect.sync(() => {
              land(withCreationProvenance(command, { createdBy: "user", creationSource: "web" }));
              return { sequence: arrived.length };
            }),
        );
        const wsClient = (session: EnvironmentAuth.AuthenticatedSession) =>
          RpcTest.makeClient(dispatchGroup).pipe(
            Effect.provide(
              Layer.merge(
                wsHandler,
                RpcAuthorization.layer(session.scopes, undefined, session.principal),
              ),
            ),
          );

        // MCP and CLI agent sends dispatch in-process, tagged as the agent, never over the socket.
        land(
          withCreationProvenance(message("agent-note"), {
            createdBy: "agent",
            creationSource: "mcp",
          }),
        );
        land(handoff("agent-handoff"));

        const raw = yield* auth.issueSession({
          scopes: AuthAdministrativeClientScopes,
          label: "curl",
        });
        const rawSession = yield* auth.authenticateHttpRequest(bearer(raw.token));
        const rawClient = yield* wsClient(rawSession);
        const refused = yield* rawClient[ORCHESTRATION_V2_WS_METHODS.dispatchCommand](
          message("raw"),
        ).pipe(Effect.flip);

        const desktop = yield* auth.exchangeBootstrapCredentialForAccessToken(
          DESKTOP_TOKEN,
          undefined,
          desktopMetadata,
        );
        const appSession = yield* auth.authenticateHttpRequest(bearer(desktop.access_token));
        yield* (yield* wsClient(appSession))[ORCHESTRATION_V2_WS_METHODS.dispatchCommand](
          message("app"),
        );
        // A phone that redeemed a pairing link is a paired device.
        const pairing = yield* auth.issuePairingCredential();
        const phone = yield* auth.exchangeBootstrapCredentialForAccessToken(
          pairing.credential,
          undefined,
          { deviceType: "mobile", os: "iOS" },
        );
        const phoneSession = yield* auth.authenticateHttpRequest(bearer(phone.access_token));
        yield* (yield* wsClient(phoneSession))[ORCHESTRATION_V2_WS_METHODS.dispatchCommand](
          message("phone"),
        );

        expect(rawSession.principal).toBe("automation");
        expect(appSession.principal).toBe("desktop-app");
        expect(phoneSession.principal).toBe("paired-device");
        expect(refused).toMatchObject({ _tag: "EnvironmentAuthorizationError" });
        expect(arrived).toEqual([
          { id: "agent-note", by: "agent", text: NOTE },
          { id: "agent-handoff", by: "agent", text: NOTE },
          { id: "app", by: "user", text: NOTE },
          { id: "phone", by: "user", text: NOTE },
        ]);
        expect(logs.filter((line) => line.includes("Refused human input"))).toHaveLength(1);
      }).pipe(
        Effect.scoped,
        Effect.provide(
          Layer.merge(
            layerEnvironmentAuth,
            Logger.layer([Logger.make((entry) => logs.push(Logger.formatLogFmt.log(entry)))]),
          ),
        ),
      );
    });

    it.effect("logs one denial with the method and principal class, never the payload", () =>
      Effect.gen(function* () {
        const logs: Array<string> = [];
        const auth = yield* EnvironmentAuth.EnvironmentAuth;
        // A directly issued session cannot borrow the desktop app's subject.
        const raw = yield* auth.issueSession({ subject: "desktop-bootstrap", label: "websocat" });
        const session = yield* auth.authenticateHttpRequest(bearer(raw.token));
        const handled: Array<string> = [];
        const client = yield* RpcTest.makeClient(dispatchGroup).pipe(
          Effect.provide(
            Layer.merge(
              dispatchGroup.toLayerHandler(ORCHESTRATION_V2_WS_METHODS.dispatchCommand, (command) =>
                Effect.sync(() => {
                  handled.push(command.commandId);
                  return { sequence: 1 };
                }),
              ),
              RpcAuthorization.layer(session.scopes, undefined, session.principal),
            ),
          ),
        );
        yield* client[ORCHESTRATION_V2_WS_METHODS.dispatchCommand](message("raw")).pipe(
          Effect.flip,
          Effect.provide(
            Logger.layer([Logger.make((entry) => logs.push(Logger.formatLogFmt.log(entry)))]),
          ),
        );

        const denials = logs.filter((line) => line.includes("Refused human input"));
        expect(handled).toEqual([]);
        expect(denials).toHaveLength(1);
        const line = denials[0]!;
        expect(line).toContain(`method=${ORCHESTRATION_V2_WS_METHODS.dispatchCommand}`);
        expect(line).toContain("principal=automation");
        expect(line).not.toContain("127.0.0.1");
      }).pipe(Effect.scoped, Effect.provide(layerEnvironmentAuth)),
    );

    it.effect("keeps a read-only session's scope error and still logs the refusal once", () =>
      Effect.gen(function* () {
        const logs: Array<string> = [];
        const auth = yield* EnvironmentAuth.EnvironmentAuth;
        const raw = yield* auth.issueSession({
          scopes: [AuthOrchestrationReadScope],
          label: "read-only-cli",
        });
        const session = yield* auth.authenticateHttpRequest(bearer(raw.token));
        const client = yield* RpcTest.makeClient(dispatchGroup).pipe(
          Effect.provide(
            Layer.merge(
              dispatchGroup.toLayerHandler(ORCHESTRATION_V2_WS_METHODS.dispatchCommand, () =>
                Effect.succeed({ sequence: 1 }),
              ),
              RpcAuthorization.layer(session.scopes, undefined, session.principal),
            ),
          ),
        );
        const refused = yield* client[ORCHESTRATION_V2_WS_METHODS.dispatchCommand](
          message("read-only"),
        ).pipe(
          Effect.flip,
          Effect.provide(
            Logger.layer([Logger.make((entry) => logs.push(Logger.formatLogFmt.log(entry)))]),
          ),
        );

        expect(refused).toMatchObject({
          _tag: "EnvironmentAuthorizationError",
          message: expect.stringContaining("missing required scope"),
        });
        const denials = logs.filter((line) => line.includes("Refused human input"));
        expect(denials).toHaveLength(1);
        expect(denials[0]).toContain("principal=automation");
      }).pipe(Effect.scoped, Effect.provide(layerEnvironmentAuth)),
    );

    // The web handler runs on its own runtime and clock, so sessions start at wall-clock time.
    it.effect("refuses a CLI token that mints a pairing code to pose as a device", () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(yield* TestClock.withLive(Clock.currentTimeMillis));
        const logs: Array<string> = [];
        const auth = yield* EnvironmentAuth.EnvironmentAuth;
        const web = yield* authRoutes(logs);
        const requestContext = Context.make(
          ServerSecretStore.ServerSecretStore,
          yield* ServerSecretStore.ServerSecretStore,
        );
        const post = (path: string, token: string, body: unknown) =>
          Effect.promise(() => web.handler(postAuth(path, token, body), requestContext));
        const arrived: Array<string> = [];
        const dispatchAs = (session: EnvironmentAuth.AuthenticatedSession) =>
          RpcTest.makeClient(dispatchGroup).pipe(
            Effect.provide(
              Layer.merge(
                dispatchGroup.toLayerHandler(
                  ORCHESTRATION_V2_WS_METHODS.dispatchCommand,
                  (command) =>
                    Effect.sync(() => {
                      arrived.push(command.commandId);
                      return { sequence: arrived.length };
                    }),
                ),
                RpcAuthorization.layer(session.scopes, undefined, session.principal),
              ),
            ),
          );

        // The CLI's default scopes include access:write, which the pairing route asks for.
        const cli = yield* auth.issueSession({ label: "curl" });
        const mint = yield* post("/api/auth/pairing-token", cli.token, {});
        const approve = yield* post("/api/auth/connect-devices/approve", cli.token, {
          pairingLinkId: "pairing-link",
        });
        // Without the refusal, the code redeems as a desktop device and its turn is the user's.
        if (mint.ok) {
          const { credential } = (yield* Effect.promise(() => mint.json())) as {
            readonly credential: string;
          };
          const posing = yield* auth.exchangeBootstrapCredentialForAccessToken(
            credential,
            undefined,
            desktopMetadata,
          );
          const session = yield* auth.authenticateHttpRequest(bearer(posing.access_token));
          const client = yield* dispatchAs(session);
          yield* client[ORCHESTRATION_V2_WS_METHODS.dispatchCommand](message("posing")).pipe(
            Effect.ignore,
          );
        }

        // A paired phone still mints a code and approves a device.
        const pairing = yield* auth.issuePairingCredential();
        const phone = yield* auth.exchangeBootstrapCredentialForAccessToken(
          pairing.credential,
          undefined,
          { deviceType: "mobile", os: "iOS" },
        );
        const appMint = yield* post("/api/auth/pairing-token", phone.access_token, {});
        const appApprove = yield* post("/api/auth/connect-devices/approve", phone.access_token, {
          pairingLinkId: "pairing-link",
        });

        expect(mint.status).toBe(403);
        expect(approve.status).toBe(403);
        expect(arrived).toEqual([]);
        expect(appMint.status).toBe(200);
        expect(appApprove.status).toBe(200);
        const denials = logs.filter((line) => line.includes("Refused human input"));
        expect(denials).toHaveLength(2);
        expect(denials[0]).toContain("method=pairingCredential");
        expect(denials[1]).toContain("method=approveConnectDevice");
        for (const line of denials) expect(line).toContain("principal=automation");
      }).pipe(Effect.scoped, Effect.provide(layerEnvironmentAuth)),
    );

    it.effect("refuses an automation session asking a linked environment for a device code", () =>
      Effect.gen(function* () {
        const logs: Array<string> = [];
        const auth = yield* EnvironmentAuth.EnvironmentAuth;
        const asked: Array<string> = [];
        const pairAs = (session: EnvironmentAuth.AuthenticatedSession) =>
          RpcTest.makeClient(pairClientGroup).pipe(
            Effect.provide(
              Layer.merge(
                pairClientGroup.toLayerHandler(WS_METHODS.peerLinksPairClient, (input) =>
                  Effect.sync(() => {
                    asked.push(input.environmentId);
                    return {
                      type: "unsupported" as const,
                      environmentId: input.environmentId,
                      label: "Linked Mac",
                      urls: [],
                      reason: "unreachable" as const,
                    };
                  }),
                ),
                RpcAuthorization.layer(session.scopes, undefined, session.principal),
              ),
            ),
          );
        const input = { environmentId: EnvironmentId.make("linked-mac") };

        const cli = yield* auth.issueSession({
          scopes: AuthAdministrativeClientScopes,
          label: "curl",
        });
        const cliSession = yield* auth.authenticateHttpRequest(bearer(cli.token));
        const cliClient = yield* pairAs(cliSession);
        const refused = yield* cliClient[WS_METHODS.peerLinksPairClient](input).pipe(
          Effect.flip,
          Effect.provide(
            Logger.layer([Logger.make((entry) => logs.push(Logger.formatLogFmt.log(entry)))]),
          ),
        );
        const desktop = yield* auth.exchangeBootstrapCredentialForAccessToken(
          DESKTOP_TOKEN,
          undefined,
          desktopMetadata,
        );
        const appClient = yield* pairAs(
          yield* auth.authenticateHttpRequest(bearer(desktop.access_token)),
        );
        yield* appClient[WS_METHODS.peerLinksPairClient](input);

        expect(refused).toMatchObject({ _tag: "EnvironmentAuthorizationError" });
        expect(asked).toEqual(["linked-mac"]);
        const denials = logs.filter((line) => line.includes("Refused human input"));
        expect(denials).toHaveLength(1);
        expect(denials[0]).toContain(`method=${WS_METHODS.peerLinksPairClient}`);
      }).pipe(Effect.scoped, Effect.provide(layerEnvironmentAuth)),
    );
  },
);

it.each([
  { subject: "desktop-bootstrap", deviceType: "desktop", principal: "desktop-app" },
  { subject: "one-time-token", deviceType: "mobile", principal: "paired-device" },
  { subject: "cloud-connect", deviceType: "mobile", principal: "paired-device" },
  { subject: "desktop-bootstrap", deviceType: "bot", principal: "automation" },
  { subject: "one-time-token", deviceType: undefined, principal: "automation" },
  { subject: "cli", deviceType: "desktop", principal: "automation" },
  { subject: "cli-issued-session", deviceType: "bot", principal: "automation" },
] as const)(
  "classifies $subject on a $deviceType client as $principal",
  ({ subject, deviceType, principal }) => {
    const client = (deviceType === undefined ? {} : { deviceType }) as AuthClientMetadata;
    expect(EnvironmentAuth.sessionPrincipal({ subject, client })).toBe(principal);
  },
);
