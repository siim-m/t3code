import { msg } from "gt-i18n";
import { translatableMessage } from "../errors/translatable.ts";
import {
  WS_METHODS,
  PullRequestOperationError,
  PullRequestRef,
  PullRequestUnavailableError,
  PullRequestInvalidateInput,
  PullRequestState,
  ProjectId,
  type EnvironmentId,
  type PullRequestRoutingResult,
  type PullRequestRoutingIdentityResult,
} from "@t3tools/contracts";
import type * as Duration from "effect/Duration";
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
const pendingActors: PendingMetadata<ActAsMe | null> = new WeakMap();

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
 * same account on both. `act-as-me` acts with the destination's own account, so it needs an
 * origin that shares actions even to read: reads and actions then come from one account.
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
  return target === "act-as-me" && acts(source) ? ("act-as-me" as const) : ("shared" as const);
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

/** A metadata probe answers within `duration` or not at all: any failure but interruption is null. */
const probe = <A, E, R>(effect: Effect.Effect<A, E, R>, duration: Duration.Input = "2 seconds") =>
  effect.pipe(
    Effect.timeout(duration),
    Effect.catchCause((cause) =>
      Cause.hasInterrupts(cause) ? Effect.interrupt : Effect.succeed(null),
    ),
  );

const originIdentity = (ref: PullRequestRef, shared: boolean, duration?: Duration.Input) => {
  const identity = probe(request(WS_METHODS.pullRequestsRouting, ref), duration);
  return shared
    ? shareMetadataRead(
        pendingRouting,
        encodeKey([ref.projectId, ref.host?.toLowerCase() ?? null, ref.repository.toLowerCase()]),
        identity,
      )
    : identity;
};

/** The environment holding act-as-me on this device; the origin wins if a race left it one too. */
const actAsMeHolder = Effect.fn("PullRequestRouting.actAsMeHolder")(function* (
  registry: EnvironmentRegistry.EnvironmentRegistry["Service"],
  originId: EnvironmentId,
) {
  const permissions = yield* PullRequestRoutingPermissions;
  let holder: EnvironmentId | undefined;
  for (const [id, entry] of yield* SubscriptionRef.get(registry.entries)) {
    if (!usable(entry) || (yield* permissions.get(entry)) !== "act-as-me") continue;
    if (!(yield* sshGrantCurrent(entry))) continue;
    if (id === originId) return id;
    holder ??= id;
  }
  return holder;
});

/** The holder this origin's pull requests are read and acted on through, if any. */
const actAsMeTarget = Effect.fn("PullRequestRouting.actAsMeTarget")(function* (
  registry: EnvironmentRegistry.EnvironmentRegistry["Service"],
  originId: EnvironmentId,
) {
  const holder = yield* actAsMeHolder(registry, originId);
  return holder !== undefined &&
    holder !== originId &&
    (yield* routeKind(registry, originId, holder, true)) === "act-as-me"
    ? holder
    : undefined;
});

type ActAsMe =
  | {
      readonly _tag: "Pinned";
      readonly environmentId: EnvironmentId;
      readonly accountId: string;
      readonly viewer: string;
    }
  /** The holder answered that it cannot act on this repository, so the origin acts as itself. */
  | { readonly _tag: "CannotAct"; readonly environmentId: EnvironmentId }
  /** Nothing confirmed the holder's account just now, so actions must not run at all. */
  | { readonly _tag: "Unverified"; readonly environmentId: EnvironmentId };

// A host or project the holder lacks is its standing answer; anything else may pass, so it must
// not let an action go out under the origin's account.
const isUnavailable = Schema.is(PullRequestUnavailableError);
const isOperationError = Schema.is(PullRequestOperationError);
const cannotAct = (error: unknown) =>
  isUnavailable(error) || (isOperationError(error) && error.operation === "resolveRepository");

/**
 * Asks the holder which account it would act with on this pull request. Any server that answers
 * also enforces `expectedAccountId`: both shipped together.
 */
const confirmActAsMe = Effect.fn("PullRequestRouting.confirmActAsMe")(function* (
  registry: EnvironmentRegistry.EnvironmentRegistry["Service"],
  holder: EnvironmentId,
  ref: PullRequestRef,
  identity: Pick<PullRequestRoutingResult, "host" | "provider"> | null,
  write: boolean,
) {
  const unverified: ActAsMe = { _tag: "Unverified", environmentId: holder };
  if (identity === null || Option.isNone(yield* connected(registry, holder))) return unverified;
  const ask = request(WS_METHODS.pullRequestsRouting, {
    projectId: ref.projectId,
    host: identity.host,
    repository: ref.repository,
    number: ref.number,
  }).pipe(
    Effect.map((answer): ActAsMe =>
      answer.provider === identity.provider &&
      answer.host.toLowerCase() === identity.host.toLowerCase()
        ? {
            _tag: "Pinned",
            environmentId: holder,
            accountId: answer.accountId,
            viewer: answer.viewer,
          }
        : { _tag: "CannotAct", environmentId: holder },
    ),
    Effect.catch((error) =>
      Effect.succeed<ActAsMe>(
        cannotAct(error) ? { _tag: "CannotAct", environmentId: holder } : unverified,
      ),
    ),
  );
  // An action waits longer: a cold sign-in check failing it is worse than a slower click.
  const answer = probe(ask, write ? "10 seconds" : "2 seconds");
  const result = yield* probe(
    registry.run(
      holder,
      write
        ? answer
        : shareMetadataRead(
            pendingActors,
            encodeKey([identity.host.toLowerCase(), ref.repository.toLowerCase()]),
            answer,
          ),
    ),
    write ? "10 seconds" : "2 seconds",
  );
  return result ?? unverified;
});

const actAsMeUnverified = (
  registry: EnvironmentRegistry.EnvironmentRegistry["Service"],
  holder: EnvironmentId,
) =>
  SubscriptionRef.get(registry.entries).pipe(
    Effect.flatMap((entries) =>
      Effect.fail(
        new EnvironmentRpcUnavailableError({
          environmentId: holder,
          ...translatableMessage(
            msg`Could not confirm your account on ${{ machine: entries.get(holder)?.target.label ?? holder }}, so nothing was sent.`,
          ),
        }),
      ),
    ),
  );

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

/** Who this device reads and acts as on a pull request, once an environment acts as me. */
export type PullRequestActor =
  | { readonly status: "me"; readonly environmentId: EnvironmentId; readonly viewer: string }
  /** The holder cannot act on this pull request, so the origin's own account does. */
  | { readonly status: "origin"; readonly environmentId: EnvironmentId; readonly viewer: string }
  /** The holder's account is unconfirmed, so actions fail instead of going out as anyone else. */
  | { readonly status: "blocked"; readonly environmentId: EnvironmentId };

/**
 * Null unless an environment acts as me for this pull request's environment. It decides through
 * the router's own resolver, so it names the account the next action goes out as.
 */
export const resolvePullRequestActor = Effect.fn("PullRequestRouting.actor")(function* (
  ref: PullRequestRef,
) {
  const origin = yield* EnvironmentSupervisor.EnvironmentSupervisor;
  const registry = yield* EnvironmentRegistry.EnvironmentRegistry;
  const originId = origin.target.environmentId;
  const holder = yield* actAsMeHolder(registry, originId);
  const target = holder === originId ? undefined : yield* actAsMeTarget(registry, originId);
  if (holder === undefined || (holder !== originId && target === undefined)) return null;
  const { allowStale: _allowStale, expectedAccountId: _expectedAccountId, ...reference } = ref;
  const identity = yield* originIdentity(reference, true);
  if (target === undefined)
    return identity === null
      ? null
      : ({ status: "me", environmentId: holder, viewer: identity.viewer } as const);
  const actAsMe = yield* confirmActAsMe(registry, target, reference, identity, false);
  if (actAsMe._tag === "Pinned")
    return { status: "me", environmentId: target, viewer: actAsMe.viewer } as const;
  return actAsMe._tag === "CannotAct" && identity !== null
    ? ({ status: "origin", environmentId: target, viewer: identity.viewer } as const)
    : ({ status: "blocked", environmentId: target } as const);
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
    const holder = yield* actAsMeTarget(registry, origin.target.environmentId);
    const alternatives = [];
    for (const [id, entry] of entries) {
      if (id === origin.target.environmentId) continue;
      // The holder is decided below; any other act-as-me grant is not this device's account.
      const kind = yield* routeKind(registry, origin.target.environmentId, id, writes.has(tag));
      if (kind !== "shared") continue;
      const session = yield* connected(registry, id);
      if (Option.isNone(session)) continue;
      if (tag === WS_METHODS.pullRequestsChecks) {
        const supported = yield* probe(
          session.value.initialConfig.pipe(
            Effect.map((config) => config.environment.capabilities.pullRequestChecks === true),
          ),
        );
        if (supported !== true) continue;
      }
      alternatives.push({ id, local: isLocal(entry) });
    }
    if (alternatives.length === 0 && holder === undefined) return yield* finish(source);

    const identity = yield* originIdentity(
      ref,
      reads.has(tag),
      holder !== undefined && writes.has(tag) ? "10 seconds" : undefined,
    );
    const actAsMe =
      holder === undefined
        ? undefined
        : yield* confirmActAsMe(registry, holder, ref, identity, writes.has(tag));
    // Once an environment acts as me here, an action goes out as me or not at all.
    if (writes.has(tag) && actAsMe?._tag === "Unverified")
      return yield* actAsMeUnverified(registry, actAsMe.environmentId);
    // The source server answers only for a host whose account it can verify.
    if (identity === null) return yield* finish(source);

    const routedInput = {
      ...input,
      host: identity.host,
      expectedAccountId: identity.accountId,
    };
    const guardedSource = sourceRead ?? (yield* Effect.cached(request(tag, routedInput)));
    const pinned = actAsMe?._tag === "Pinned" ? actAsMe : undefined;
    const local = alternatives.filter((entry) => entry.local);
    const remote = alternatives.filter((entry) => !entry.local);
    const sourceLocal = sourceEntry !== undefined && isLocal(sourceEntry);
    const candidates =
      pinned !== undefined && writes.has(tag)
        ? [pinned.environmentId]
        : [
            ...(pinned === undefined ? [] : [pinned.environmentId]),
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
      const alternate = probe(
        request(WS_METHODS.pullRequestsRoutingIdentity, { host: identity.host }),
      );
      return registry
        .run(
          id,
          reads.has(tag)
            ? shareMetadataRead(pendingIdentities, identity.host.toLowerCase(), alternate)
            : alternate,
        )
        .pipe(
          probe,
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
        if (id !== origin.target.environmentId) {
          const asMe = pinned !== undefined && id === pinned.environmentId;
          const kind = asMe ? "act-as-me" : "shared";
          const accountId = asMe ? pinned.accountId : yield* sharedAccount(id);
          // The grant may have changed while the probes ran.
          const current = yield* routeKind(
            registry,
            origin.target.environmentId,
            id,
            writes.has(tag),
          );
          if (accountId === null || current !== kind)
            return yield* writes.has(tag) && kind === "act-as-me"
              ? actAsMeUnverified(registry, id)
              : visit(index + 1);
          destinationInput = { ...routedInput, expectedAccountId: accountId };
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
        // An action pinned to me is the only candidate, so it never falls back to another account.
        return yield* attempt.pipe(
          Effect.catchIf(
            (error) =>
              (reads.has(tag) || rejectedBeforeDispatch(error)) && index + 1 < candidates.length,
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
    const actsAsMe = (yield* actAsMeTarget(registry, origin.target.environmentId)) !== undefined;
    let allowed = actsAsMe;
    for (const id of entries.keys()) {
      if (allowed) break;
      allowed =
        id !== origin.target.environmentId &&
        (yield* routeKind(registry, origin.target.environmentId, id, false)) !== null;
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
