import { msg } from "gt-i18n";
import { translatableMessage } from "../errors/translatable.ts";
import {
  WS_METHODS,
  PullRequestRef,
  PullRequestInvalidateInput,
  PullRequestState,
  ProjectId,
  type EnvironmentId,
  type PullRequestRoutingResult,
  type PullRequestRoutingIdentityResult,
} from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Cause from "effect/Cause";
import * as Deferred from "effect/Deferred";
import * as Exit from "effect/Exit";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import * as SubscriptionRef from "effect/SubscriptionRef";

import * as EnvironmentRegistry from "../connection/registry.ts";
import * as EnvironmentSupervisor from "../connection/supervisor.ts";
import {
  PullRequestRoutingPermissions,
  pullRequestRoutingConnectionKey,
} from "../connection/pullRequestRoutingPermissions.ts";
import type { ConnectionCatalogEntry } from "../connection/catalog.ts";
import * as ConnectionProfileStore from "../connection/profileStore.ts";
import type { RpcSession } from "../rpc/session.ts";
import {
  requestGuarded as request,
  EnvironmentRpcUnavailableError,
  type EnvironmentRpcInput,
  type EnvironmentUnaryRpcTag,
} from "../rpc/client.ts";

const reads = new Set<string>([
  WS_METHODS.pullRequestsSummary,
  WS_METHODS.pullRequestsStack,
  WS_METHODS.pullRequestsDetail,
  WS_METHODS.pullRequestsPreview,
  WS_METHODS.pullRequestsChecks,
  WS_METHODS.pullRequestsActivity,
  WS_METHODS.pullRequestsThreadComments,
  WS_METHODS.pullRequestsDiffFileContents,
  WS_METHODS.pullRequestsFilesViewed,
  WS_METHODS.pullRequestsChangeBreakdown,
  WS_METHODS.pullRequestsReviewerCandidates,
  WS_METHODS.pullRequestsLabelCandidates,
]);
// Review guides are not routed: each server keeps its own, so another server answering would
// report none, or start a run nobody on the pull request's own server can see.
const writes = new Set<string>([
  WS_METHODS.pullRequestsSetFilesViewed,
  WS_METHODS.pullRequestsRunAction,
  WS_METHODS.pullRequestsUpdate,
  WS_METHODS.pullRequestsComment,
  WS_METHODS.pullRequestsUpdateComment,
  WS_METHODS.pullRequestsSubmitReview,
  WS_METHODS.pullRequestsReplyToThread,
  WS_METHODS.pullRequestsSetReaction,
  WS_METHODS.pullRequestsSetThreadResolution,
  WS_METHODS.pullRequestsRequestReviewers,
  WS_METHODS.pullRequestsSetLabels,
]);
const isRef = Schema.is(PullRequestRef);
const hasState = Schema.is(
  Schema.Struct({ state: PullRequestState, isDraft: Schema.optional(Schema.Boolean) }),
);
const isInvalidation = Schema.is(PullRequestInvalidateInput);
const readTimeout = (environmentId: EnvironmentId) =>
  Effect.timeoutOrElse({
    duration: "30 seconds",
    orElse: () =>
      Effect.fail(
        new EnvironmentRpcUnavailableError({
          environmentId,
          ...translatableMessage(msg("The environment did not respond to the PR request.")),
        }),
      ),
  });
interface RoutedRead {
  origin: EnvironmentId;
  reference: PullRequestRef;
  targets: Set<EnvironmentId>;
}
const routedReads = new WeakMap<
  EnvironmentRegistry.EnvironmentRegistry["Service"],
  Map<string, RoutedRead>
>();
const isUnregistered = Schema.is(EnvironmentRegistry.EnvironmentNotRegisteredError);
const encodeKey = Schema.encodeSync(
  Schema.fromJsonString(Schema.Array(Schema.NullOr(Schema.String))),
);
type PendingMetadata<A> = WeakMap<RpcSession, Map<string, Deferred.Deferred<Exit.Exit<A>>>>;
const pendingRouting: PendingMetadata<PullRequestRoutingResult | null> = new WeakMap();
const pendingIdentities: PendingMetadata<PullRequestRoutingIdentityResult | null> = new WeakMap();
const pendingActors: PendingMetadata<PullRequestRoutingResult | null> = new WeakMap();

function shareMetadataRead<A, R>(
  pending: PendingMetadata<A>,
  key: string,
  probe: Effect.Effect<A, never, R>,
): Effect.Effect<A, never, R | EnvironmentSupervisor.EnvironmentSupervisor> {
  return Effect.uninterruptibleMask((restore) =>
    Effect.gen(function* () {
      const supervisor = yield* EnvironmentSupervisor.EnvironmentSupervisor;
      const session = yield* SubscriptionRef.get(supervisor.session);
      if (Option.isNone(session)) return yield* restore(probe);
      const entries =
        pending.get(session.value) ?? new Map<string, Deferred.Deferred<Exit.Exit<A>>>();
      pending.set(session.value, entries);
      const existing = entries.get(key);
      if (existing !== undefined) {
        const result = yield* restore(Deferred.await(existing));
        // A cancelled first reader must not cancel the other readers waiting on its probe.
        return yield* restore(
          Exit.hasInterrupts(result) ? shareMetadataRead(pending, key, probe) : result,
        );
      }
      const result = Deferred.makeUnsafe<Exit.Exit<A>>();
      entries.set(key, result);
      return yield* restore(probe).pipe(
        Effect.onExit((exit) =>
          Effect.sync(() => entries.delete(key)).pipe(
            Effect.andThen(Deferred.succeed(result, exit)),
          ),
        ),
      );
    }),
  );
}

function isLocal(entry: ConnectionCatalogEntry): boolean {
  const url =
    entry.target._tag === "PrimaryConnectionTarget"
      ? entry.target.httpBaseUrl
      : Option.isSome(entry.profile) && entry.profile.value._tag === "BearerConnectionProfile"
        ? entry.profile.value.httpBaseUrl
        : undefined;
  if (url === undefined) return false;
  try {
    return ["localhost", "127.0.0.1", "[::1]"].includes(new URL(url).hostname);
  } catch {
    return false;
  }
}

function rejectedBeforeDispatch(error: unknown): boolean {
  return (
    typeof error === "object" &&
    error !== null &&
    "_tag" in error &&
    (error._tag === "EnvironmentRpcUnavailableError" ||
      error._tag === "EnvironmentNotRegisteredError" ||
      (error._tag === "PullRequestOperationError" &&
        "operation" in error &&
        error.operation === "routeIdentity"))
  );
}

/** A saved SSH grant still names the profile the connection uses now. */
const sshGrantCurrent = Effect.fn("PullRequestRouting.sshGrantCurrent")(function* (
  entry: ConnectionCatalogEntry,
) {
  if (entry.target._tag !== "SshConnectionTarget") return true;
  const profiles = yield* Effect.serviceOption(ConnectionProfileStore.ConnectionProfileStore);
  if (Option.isNone(profiles)) return false;
  const profile = yield* profiles.value
    .get(entry.target.connectionId)
    .pipe(Effect.orElseSucceed(() => Option.none()));
  const key = pullRequestRoutingConnectionKey(entry);
  return key !== null && key === pullRequestRoutingConnectionKey({ ...entry, profile });
});

const usable = (entry: ConnectionCatalogEntry | undefined): entry is ConnectionCatalogEntry =>
  entry?.enabled === true && entry.unsupportedReason === undefined;

/**
 * How a request may reach `destinationId` from `originId`; both must allow it. `shared` needs the
 * same account on both, while `act-as-me` acts with the destination's own account.
 */
const routeKind = Effect.fn("PullRequestRouting.routeKind")(function* (
  registry: EnvironmentRegistry.EnvironmentRegistry["Service"],
  originId: EnvironmentId,
  destinationId: EnvironmentId,
  write: boolean,
) {
  const entries = yield* SubscriptionRef.get(registry.entries);
  const origin = entries.get(originId);
  const destination = entries.get(destinationId);
  if (!usable(origin) || !usable(destination)) return null;
  const permissions = yield* PullRequestRoutingPermissions;
  const source = yield* permissions.get(origin);
  const target = yield* permissions.get(destination);
  const acts = (permission: typeof source) =>
    permission === "read-write" || permission === "act-as-me";
  const allowed = write ? acts(source) && acts(target) : source !== "off" && target !== "off";
  if (!allowed || !(yield* sshGrantCurrent(origin)) || !(yield* sshGrantCurrent(destination)))
    return null;
  return target === "act-as-me" ? ("act-as-me" as const) : ("shared" as const);
});

const connected = (
  registry: EnvironmentRegistry.EnvironmentRegistry["Service"],
  environmentId: EnvironmentId,
) =>
  registry
    .run(
      environmentId,
      EnvironmentSupervisor.EnvironmentSupervisor.pipe(
        Effect.flatMap((supervisor) => SubscriptionRef.get(supervisor.session)),
      ),
    )
    .pipe(Effect.orElseSucceed(() => Option.none()));

const originIdentity = (ref: PullRequestRef, shared: boolean) => {
  const probe = request(WS_METHODS.pullRequestsRouting, ref).pipe(
    Effect.timeout("2 seconds"),
    Effect.catchCause((cause) =>
      Cause.hasInterrupts(cause) ? Effect.interrupt : Effect.succeed(null),
    ),
  );
  return shared
    ? shareMetadataRead(
        pendingRouting,
        encodeKey([ref.projectId, ref.host?.toLowerCase() ?? null, ref.repository.toLowerCase()]),
        probe,
      )
    : probe;
};

/**
 * The account `environmentId` acts with on this pull request's repository, or null when it cannot
 * act there. Any server that answers this also enforces `expectedAccountId`; both shipped together.
 */
const actAsMeAccount = (
  registry: EnvironmentRegistry.EnvironmentRegistry["Service"],
  environmentId: EnvironmentId,
  ref: PullRequestRef,
  identity: Pick<PullRequestRoutingResult, "host" | "provider">,
  shared: boolean,
) => {
  const probe = request(WS_METHODS.pullRequestsRouting, {
    projectId: ref.projectId,
    host: identity.host,
    repository: ref.repository,
    number: ref.number,
  }).pipe(
    Effect.timeout("2 seconds"),
    Effect.catchCause((cause) =>
      Cause.hasInterrupts(cause) ? Effect.interrupt : Effect.succeed(null),
    ),
  );
  return registry
    .run(
      environmentId,
      shared
        ? shareMetadataRead(
            pendingActors,
            encodeKey([identity.host.toLowerCase(), ref.repository.toLowerCase()]),
            probe,
          )
        : probe,
    )
    .pipe(
      Effect.timeout("2 seconds"),
      Effect.catchCause((cause) =>
        Cause.hasInterrupts(cause) ? Effect.interrupt : Effect.succeed(null),
      ),
      Effect.map((actor) =>
        actor !== null &&
        actor.provider === identity.provider &&
        actor.host.toLowerCase() === identity.host.toLowerCase()
          ? actor
          : null,
      ),
    );
};

function matchesReference(reference: PullRequestRef, filter: PullRequestRef): boolean {
  return (
    reference.projectId === filter.projectId &&
    reference.repository.toLowerCase() === filter.repository.toLowerCase() &&
    reference.number === filter.number &&
    (filter.host === undefined || reference.host?.toLowerCase() === filter.host.toLowerCase())
  );
}

const invalidateTarget = Effect.fn("PullRequestRouting.invalidateTarget")(function* (
  registry: EnvironmentRegistry.EnvironmentRegistry["Service"],
  origin: EnvironmentId,
  target: EnvironmentId,
  inputs: ReadonlyArray<PullRequestInvalidateInput>,
) {
  if (target !== origin && (yield* routeKind(registry, origin, target, false)) === null) return;
  yield* Effect.forEach(
    inputs,
    (input) =>
      registry.run(target, request(WS_METHODS.pullRequestsInvalidate, input)).pipe(
        // A stalled reader must not delay the write's answer.
        Effect.timeoutOption("1 second"),
        Effect.orElseSucceed(() => undefined),
      ),
    { concurrency: 3, discard: true },
  );
});

/**
 * The origin owns the threads linked to this pull request, but a routed read never reaches it.
 * Tell it which state the read saw so it checks again.
 */
const reportState = (
  { allowStale: _allowStale, expectedAccountId: _expectedAccountId, ...reference }: PullRequestRef,
  status: { readonly state: PullRequestState; readonly isDraft?: boolean | undefined },
) =>
  request(WS_METHODS.pullRequestsReportState, {
    reference,
    state: status.state,
    ...(status.isDraft === undefined ? {} : { isDraft: status.isDraft }),
  }).pipe(Effect.timeoutOption("5 seconds"), Effect.ignore, Effect.forkDetach, Effect.asVoid);

export interface PullRequestActor {
  /** The environment whose sign-in this device acts with. */
  readonly environmentId: EnvironmentId;
  /** The login reads and actions on this pull request use from this device. */
  readonly viewer: string;
  /** False when that environment cannot act on this pull request here, so another account does. */
  readonly actingAsMe: boolean;
}

/**
 * Who this device reads and acts as on a pull request, or null when no environment acts as me.
 * It runs the router's own probes, so what it reports is where the next action goes.
 */
export const resolvePullRequestActor = Effect.fn("PullRequestRouting.actor")(function* (
  ref: PullRequestRef,
) {
  const origin = yield* EnvironmentSupervisor.EnvironmentSupervisor;
  const registry = yield* EnvironmentRegistry.EnvironmentRegistry;
  const originId = origin.target.environmentId;
  const entries = yield* SubscriptionRef.get(registry.entries);
  const permissions = yield* PullRequestRoutingPermissions;
  const originEntry = entries.get(originId);
  const actsHere =
    usable(originEntry) &&
    (yield* permissions.get(originEntry)) === "act-as-me" &&
    (yield* sshGrantCurrent(originEntry));
  let actor: EnvironmentId | undefined = actsHere ? originId : undefined;
  for (const id of entries.keys()) {
    if (actor !== undefined) break;
    if (id !== originId && (yield* routeKind(registry, originId, id, false)) === "act-as-me")
      actor = id;
  }
  if (actor === undefined) return null;
  const { allowStale: _allowStale, expectedAccountId: _expectedAccountId, ...reference } = ref;
  const identity = yield* originIdentity(reference, true);
  if (identity === null) return null;
  if (actor === originId)
    return { environmentId: actor, viewer: identity.viewer, actingAsMe: true };
  const account =
    (yield* routeKind(registry, originId, actor, true)) === "act-as-me" &&
    Option.isSome(yield* connected(registry, actor))
      ? yield* actAsMeAccount(registry, actor, reference, identity, true)
      : null;
  return account === null
    ? { environmentId: actor, viewer: identity.viewer, actingAsMe: false }
    : { environmentId: actor, viewer: account.viewer, actingAsMe: true };
});

export interface PullRequestRouterOptions {
  /**
   * Called on each successful read whose reply carries a `projectId`: passes the origin
   * environment's serving project when the origin answered, or `undefined` when an alternate
   * answered and its reply was rewritten to the requested presentation `projectId`.
   */
  readonly onServingProject?: (
    environmentId: EnvironmentId,
    reference: PullRequestRef,
    servingProjectId: ProjectId | undefined,
  ) => void;
}

/** Credentials stay on their environments. Only a verified host and account cross the wire. */
export function createPullRequestRouter(options?: PullRequestRouterOptions) {
  const reportServingProject = (
    environmentId: EnvironmentId,
    reference: PullRequestRef,
    result: unknown,
    fromOrigin: boolean,
  ) => {
    if (
      options?.onServingProject === undefined ||
      typeof result !== "object" ||
      result === null ||
      !("projectId" in result) ||
      typeof result.projectId !== "string"
    ) {
      return;
    }
    options.onServingProject(
      environmentId,
      reference,
      fromOrigin ? ProjectId.make(result.projectId) : undefined,
    );
  };

  const routedRequest = Effect.fn("PullRequestRouting.request")(function* <
    T extends EnvironmentUnaryRpcTag,
  >(tag: T, input: EnvironmentRpcInput<T>, sourceRead?: ReturnType<typeof request<T>>) {
    const source = sourceRead ?? request(tag, input);
    if (tag === WS_METHODS.pullRequestsInvalidate && isInvalidation(input)) {
      const result = yield* request(tag, input);
      const origin = yield* EnvironmentSupervisor.EnvironmentSupervisor;
      const registry = yield* EnvironmentRegistry.EnvironmentRegistry;
      const used = routedReads.get(registry);
      const targets = new Map<EnvironmentId, PullRequestRef>();
      for (const entry of used?.values() ?? []) {
        if (entry.origin !== origin.target.environmentId) continue;
        const ref = input.reference;
        if (ref !== undefined && !matchesReference(entry.reference, ref)) continue;
        for (const target of entry.targets) targets.set(target, entry.reference);
        if (input.reference !== undefined)
          targets.set(origin.target.environmentId, entry.reference);
      }
      yield* Effect.forEach(
        targets,
        ([target, reference]) =>
          invalidateTarget(registry, origin.target.environmentId, target, [
            { ...input, ...(input.reference === undefined ? {} : { reference }) },
          ]),
        { concurrency: 4, discard: true },
      );
      return result;
    }
    if ((!reads.has(tag) && !writes.has(tag)) || !isRef(input)) {
      return yield* request(tag, input);
    }
    const ref = input;
    const origin = yield* EnvironmentSupervisor.EnvironmentSupervisor;
    const registry = yield* EnvironmentRegistry.EnvironmentRegistry;
    const entries = yield* SubscriptionRef.get(registry.entries);
    const sourceEntry = entries.get(origin.target.environmentId);
    const used = routedReads.get(registry) ?? new Map<string, RoutedRead>();
    routedReads.set(registry, used);
    const refKey = encodeKey([
      origin.target.environmentId,
      ref.projectId,
      ref.host?.toLowerCase() ?? null,
      ref.repository.toLowerCase(),
      String(ref.number),
    ]);
    const invalidateReaders = Effect.suspend(() => {
      if (!writes.has(tag) || used.size === 0) return Effect.void;
      const targets = new Map<EnvironmentId, PullRequestRef[]>([
        [origin.target.environmentId, [ref]],
      ]);
      for (const entry of used.values()) {
        if (entry.origin !== origin.target.environmentId || !matchesReference(entry.reference, ref))
          continue;
        for (const target of [...entry.targets, origin.target.environmentId]) {
          const refs = targets.get(target) ?? [];
          if (!refs.some((existing) => existing.host === entry.reference.host))
            refs.push(entry.reference);
          targets.set(target, refs);
        }
      }
      return Effect.forEach(
        targets,
        ([target, refs]) =>
          invalidateTarget(registry, origin.target.environmentId, target, [
            ...refs.map((reference) => ({
              reference,
              ...(tag === WS_METHODS.pullRequestsSetFilesViewed ? { filesViewedOnly: true } : {}),
            })),
            ...(tag === WS_METHODS.pullRequestsSetFilesViewed ? [] : [{}]),
          ]),
        { concurrency: 4, discard: true },
      );
    });
    // A failed viewed-files batch may have applied some paths. Other writes invalidate on success.
    const finish = (operation: ReturnType<typeof request<T>>) =>
      tag === WS_METHODS.pullRequestsSetFilesViewed
        ? operation.pipe(Effect.ensuring(invalidateReaders))
        : operation.pipe(Effect.tap(() => invalidateReaders));
    const alternatives = [];
    for (const [id, entry] of entries) {
      if (id === origin.target.environmentId) continue;
      const kind = yield* routeKind(registry, origin.target.environmentId, id, writes.has(tag));
      if (kind === null) continue;
      const session = yield* connected(registry, id);
      if (Option.isNone(session)) continue;
      if (tag === WS_METHODS.pullRequestsChecks) {
        const supported = yield* session.value.initialConfig.pipe(
          Effect.map((config) => config.environment.capabilities.pullRequestChecks === true),
          Effect.timeout("2 seconds"),
          Effect.catchCause((cause) =>
            Cause.hasInterrupts(cause) ? Effect.interrupt : Effect.succeed(false),
          ),
        );
        if (!supported) continue;
      }
      alternatives.push({ id, local: isLocal(entry), kind });
    }
    if (alternatives.length === 0) return yield* finish(source);

    const identity = yield* originIdentity(ref, reads.has(tag));
    // The source server answers only for a host whose account it can verify.
    if (identity === null) return yield* finish(source);

    const routedInput = {
      ...input,
      host: identity.host,
      expectedAccountId: identity.accountId,
    };
    const guardedSource = sourceRead ?? (yield* Effect.cached(request(tag, routedInput)));
    const actAsMe = alternatives.find((entry) => entry.kind === "act-as-me");
    const shared = alternatives.filter((entry) => entry !== actAsMe);
    const local = shared.filter((entry) => entry.local);
    const remote = shared.filter((entry) => !entry.local);
    const sourceLocal = sourceEntry !== undefined && isLocal(sourceEntry);
    const candidates = [
      ...(actAsMe === undefined ? [] : [actAsMe.id]),
      ...(sourceLocal && writes.has(tag) ? [origin.target.environmentId] : []),
      ...local.map((entry) => entry.id),
      ...(!sourceLocal && writes.has(tag) ? [origin.target.environmentId] : []),
      ...remote.map((entry) => entry.id),
      ...(reads.has(tag) ? [origin.target.environmentId] : []),
    ];
    const run = (
      id: EnvironmentId,
      destinationInput: EnvironmentRpcInput<T>,
    ): ReturnType<typeof request<T>> =>
      (id === origin.target.environmentId
        ? guardedSource
        : registry.run(id, request(tag, destinationInput))
      ).pipe(
        Effect.tap((result) =>
          id !== origin.target.environmentId && hasState(result)
            ? reportState(ref, result)
            : Effect.void,
        ),
        Effect.tap(() =>
          Effect.sync(() => {
            const entry = used.get(refKey) ?? {
              origin: origin.target.environmentId,
              reference: { ...ref, host: identity.host },
              targets: new Set<EnvironmentId>(),
            };
            entry.targets.add(id);
            if (used.size >= 256 && !used.has(refKey)) {
              const oldest = used.keys().next().value;
              if (oldest !== undefined) used.delete(oldest);
            }
            used.set(refKey, entry);
          }),
        ),
        Effect.mapError((error) =>
          isUnregistered(error)
            ? new EnvironmentRpcUnavailableError({
                environmentId: id,
                ...translatableMessage(msg("The environment was removed.")),
              })
            : error,
        ),
      );
    // An older server would discard expectedAccountId. Verify it implements the guard first.
    const sharedAccount = (id: EnvironmentId) => {
      const probe = request(WS_METHODS.pullRequestsRoutingIdentity, { host: identity.host }).pipe(
        Effect.timeout("2 seconds"),
        Effect.catchCause((cause) =>
          Cause.hasInterrupts(cause) ? Effect.interrupt : Effect.succeed(null),
        ),
      );
      return registry
        .run(
          id,
          reads.has(tag)
            ? shareMetadataRead(pendingIdentities, identity.host.toLowerCase(), probe)
            : probe,
        )
        .pipe(
          Effect.timeout("2 seconds"),
          Effect.catchCause((cause) =>
            Cause.hasInterrupts(cause) ? Effect.interrupt : Effect.succeed(null),
          ),
          Effect.map((alternate) =>
            alternate !== null &&
            alternate.provider === identity.provider &&
            alternate.host.toLowerCase() === identity.host.toLowerCase() &&
            alternate.accountId === identity.accountId
              ? alternate.accountId
              : null,
          ),
        );
    };
    const visit = (index: number): ReturnType<typeof request<T>> => {
      const id = candidates[index];
      if (id === undefined) return guardedSource;
      return Effect.gen(function* () {
        let destinationInput: EnvironmentRpcInput<T> = routedInput;
        let pinnedToMe = false;
        if (id !== origin.target.environmentId) {
          const kind = yield* routeKind(registry, origin.target.environmentId, id, writes.has(tag));
          if (kind === null) return yield* visit(index + 1);
          const accountId =
            kind === "act-as-me"
              ? ((yield* actAsMeAccount(registry, id, ref, identity, reads.has(tag)))?.accountId ??
                null)
              : yield* sharedAccount(id);
          if (accountId === null) return yield* visit(index + 1);
          // The grant may have changed while the probe ran.
          if (
            (yield* routeKind(registry, origin.target.environmentId, id, writes.has(tag))) !== kind
          )
            return yield* visit(index + 1);
          destinationInput = { ...routedInput, expectedAccountId: accountId };
          pinnedToMe = kind === "act-as-me";
        }
        const operation = run(id, destinationInput);
        const fromAlternate = id !== origin.target.environmentId;
        const attempt = (reads.has(tag) ? operation.pipe(readTimeout(id)) : operation).pipe(
          Effect.map((result) =>
            fromAlternate && typeof result === "object" && result !== null && "projectId" in result
              ? {
                  ...result,
                  projectId: ref.projectId,
                  ...(tag === WS_METHODS.pullRequestsDetail
                    ? { projectTitle: identity.projectTitle, workspaceRoot: identity.workspaceRoot }
                    : {}),
                }
              : result,
          ),
          Effect.tap((result) =>
            reads.has(tag) && fromAlternate
              ? Effect.sync(() =>
                  reportServingProject(origin.target.environmentId, ref, result, false),
                )
              : Effect.void,
          ),
        );
        // Once this device acts as me, an action never quietly falls back to another account.
        return yield* attempt.pipe(
          Effect.catchIf(
            (error) =>
              (reads.has(tag) || (!pinnedToMe && rejectedBeforeDispatch(error))) &&
              index + 1 < candidates.length,
            () => visit(index + 1),
          ),
        );
      });
    };
    return yield* finish(visit(0));
  });

  return Effect.fn("PullRequestRouting.readOrWrite")(function* <T extends EnvironmentUnaryRpcTag>(
    tag: T,
    input: EnvironmentRpcInput<T>,
  ) {
    if (!reads.has(tag) || !isRef(input)) return yield* routedRequest(tag, input);
    const origin = yield* EnvironmentSupervisor.EnvironmentSupervisor;
    const observeOrigin = <A, E, R>(effect: Effect.Effect<A, E, R>) =>
      effect.pipe(
        Effect.tap((result) =>
          Effect.sync(() => reportServingProject(origin.target.environmentId, input, result, true)),
        ),
      );
    const registry = yield* EnvironmentRegistry.EnvironmentRegistry;
    const entries = yield* SubscriptionRef.get(registry.entries);
    if (entries.size < 2) return yield* observeOrigin(request(tag, input));
    let allowed = false;
    let actsAsMe = false;
    for (const id of entries.keys()) {
      if (id === origin.target.environmentId) continue;
      const kind = yield* routeKind(registry, origin.target.environmentId, id, false);
      allowed ||= kind !== null;
      actsAsMe = kind === "act-as-me";
      if (actsAsMe) break;
    }
    if (!allowed) return yield* observeOrigin(request(tag, input));
    const strictInput = { ...input, allowStale: false };
    const source = yield* Effect.cached(
      observeOrigin(request(tag, strictInput).pipe(readTimeout(origin.target.environmentId))),
    );
    const sourceEntry = entries.get(origin.target.environmentId);
    const routed = routedRequest(tag, strictInput, source);
    // Acting as me reads as me too, so the view offers what my account may do.
    return yield* (
      sourceEntry !== undefined && isLocal(sourceEntry) && !actsAsMe
        ? source.pipe(Effect.catch(() => routed))
        : routed
    ).pipe(
      Effect.catch((error) =>
        input.allowStale !== false &&
        (tag === WS_METHODS.pullRequestsSummary || tag === WS_METHODS.pullRequestsDetail)
          ? observeOrigin(request(tag, input))
          : Effect.fail(error),
      ),
    );
  });
}
