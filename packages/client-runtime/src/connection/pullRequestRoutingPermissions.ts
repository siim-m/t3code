import { msg } from "gt-i18n";
import { translatableDetail } from "../errors/translatable.ts";
import { EnvironmentId } from "@t3tools/contracts";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import * as Semaphore from "effect/Semaphore";
import * as Stream from "effect/Stream";
import * as SubscriptionRef from "effect/SubscriptionRef";

import type { ConnectionCatalogEntry } from "./catalog.ts";
import { ConnectionBlockedError, type ConnectionAttemptError } from "./model.ts";

/**
 * `act-as-me` is `read-write` that answers with its own sign-in, whichever account the other
 * environment uses, so this device reads and acts as me. One environment at most.
 */
export const PullRequestRoutingPermission = Schema.Literals([
  "off",
  "read",
  "read-write",
  "act-as-me",
]);
export type PullRequestRoutingPermission = typeof PullRequestRoutingPermission.Type;
// Grants keep their original levels, with `actAsMe` beside them: clients that predate it share
// this storage, ignore the flag, and would reject the whole document over a new level.
export const StoredPullRequestRoutingPermission = Schema.Struct({
  environmentId: EnvironmentId,
  connectionKey: Schema.String,
  permission: Schema.Literals(["off", "read", "read-write"]),
  actAsMe: Schema.optionalKey(Schema.Literal(true)),
});
export type StoredPullRequestRoutingPermission = typeof StoredPullRequestRoutingPermission.Type;

/**
 * Trust belongs to the saved endpoints, never to an environment id advertised
 * by a server alone. With several routes the key covers all of them, sorted so
 * reordering keeps trust but adding or changing an address revokes it.
 */
export function pullRequestRoutingConnectionKey(entry: ConnectionCatalogEntry): string | null {
  const routes = [
    { target: entry.target, profile: entry.profile },
    ...(entry.alternateRoutes ?? []),
  ].filter((route) => {
    const profile = Option.getOrNull(route.profile);
    return !(profile?._tag === "BearerConnectionProfile" && profile.learned === true);
  });
  if (routes.length === 1) return routeConnectionKey(routes[0]!.target, routes[0]!.profile);
  const keys = routes.map((route) => routeConnectionKey(route.target, route.profile));
  return keys.every((key) => key !== null) ? JSON.stringify([...keys].sort()) : null;
}

function routeConnectionKey(
  target: ConnectionCatalogEntry["target"],
  routeProfile: ConnectionCatalogEntry["profile"],
): string | null {
  const entry = { profile: routeProfile };
  if (target._tag === "RelayConnectionTarget")
    return JSON.stringify([target._tag, target.environmentId]);
  const profile = Option.getOrNull(entry.profile);
  if (target._tag === "SshConnectionTarget") {
    if (profile?._tag !== "SshConnectionProfile") return null;
    const { alias, hostname, username, port } = profile.target;
    return JSON.stringify([target._tag, target.environmentId, alias, hostname, username, port]);
  }
  const baseUrls =
    target._tag === "PrimaryConnectionTarget"
      ? [target.httpBaseUrl, target.wsBaseUrl]
      : profile?._tag === "BearerConnectionProfile"
        ? [profile.httpBaseUrl, profile.wsBaseUrl]
        : null;
  if (baseUrls === null) return null;
  try {
    const urls = baseUrls.map((baseUrl) => new URL(baseUrl));
    if (
      !["http:", "https:"].includes(urls[0]!.protocol) ||
      !["ws:", "wss:"].includes(urls[1]!.protocol) ||
      urls.some((url) => url.username || url.password)
    )
      return null;
    return JSON.stringify([
      target._tag,
      target.environmentId,
      ...urls.map((url) => url.href.replace(/\/+$/, "")),
    ]);
  } catch {
    return null;
  }
}

export function pullRequestRoutingPermissionFor(
  entry: ConnectionCatalogEntry,
  permissions: ReadonlyArray<StoredPullRequestRoutingPermission>,
): PullRequestRoutingPermission {
  const key = pullRequestRoutingConnectionKey(entry);
  const grant =
    key === null ? undefined : permissions.find((permission) => permission.connectionKey === key);
  if (grant === undefined) return "off";
  return grant.actAsMe === true && grant.permission === "read-write"
    ? "act-as-me"
    : grant.permission;
}

/**
 * The grants once `entry` holds `permission`, or null when it has no saved endpoint to bind
 * trust to. Acting as me moves rather than multiplies: the previous holder keeps read and act.
 */
export function grantPullRequestRoutingPermission(
  grants: ReadonlyArray<StoredPullRequestRoutingPermission>,
  entry: ConnectionCatalogEntry,
  permission: PullRequestRoutingPermission,
): ReadonlyArray<StoredPullRequestRoutingPermission> | null {
  const connectionKey = pullRequestRoutingConnectionKey(entry);
  if (connectionKey === null) return null;
  const { environmentId } = entry.target;
  const others = grants
    .filter((grant) => grant.environmentId !== environmentId)
    .map((grant) => {
      if (permission !== "act-as-me" || grant.actAsMe !== true) return grant;
      const { actAsMe: _actAsMe, ...demoted } = grant;
      return demoted;
    });
  if (permission === "off") return others;
  return [
    ...others,
    permission === "act-as-me"
      ? { environmentId, connectionKey, permission: "read-write", actAsMe: true }
      : { environmentId, connectionKey, permission },
  ];
}

export class PullRequestRoutingPermissions extends Context.Reference<{
  readonly get: (entry: ConnectionCatalogEntry) => Effect.Effect<PullRequestRoutingPermission>;
  readonly changes: Stream.Stream<ReadonlyArray<StoredPullRequestRoutingPermission>>;
  readonly set: (
    entry: ConnectionCatalogEntry,
    permission: PullRequestRoutingPermission,
  ) => Effect.Effect<void, ConnectionAttemptError>;
  readonly forget: (environmentId: EnvironmentId) => Effect.Effect<void, ConnectionAttemptError>;
}>("@t3tools/client-runtime/connection/PullRequestRoutingPermissions", {
  defaultValue: () => ({
    get: () => Effect.succeed("off"),
    changes: Stream.succeed([]),
    set: () =>
      Effect.fail(
        new ConnectionBlockedError({
          reason: "unsupported",
          ...translatableDetail(
            msg("Pull request routing preferences are unavailable on this client."),
          ),
        }),
      ),
    forget: () => Effect.void,
  }),
}) {}

export const makePullRequestRoutingPermissions = Effect.fn("makePullRequestRoutingPermissions")(
  function* (storage: {
    readonly read: Effect.Effect<
      ReadonlyArray<StoredPullRequestRoutingPermission>,
      ConnectionAttemptError
    >;
    readonly write: (
      permissions: ReadonlyArray<StoredPullRequestRoutingPermission>,
    ) => Effect.Effect<void, ConnectionAttemptError>;
  }) {
    const state = yield* SubscriptionRef.make(yield* storage.read);
    const lock = yield* Semaphore.make(1);
    const update = (
      transform: (
        current: ReadonlyArray<StoredPullRequestRoutingPermission>,
      ) => ReadonlyArray<StoredPullRequestRoutingPermission>,
    ) =>
      lock.withPermits(1)(
        Effect.gen(function* () {
          const current = yield* SubscriptionRef.get(state);
          const next = transform(current);
          if (next === current) return;
          yield* storage.write(next);
          yield* SubscriptionRef.set(state, next);
        }),
      );
    return PullRequestRoutingPermissions.of({
      get: Effect.fn("PullRequestRoutingPermissions.get")(function (entry) {
        return SubscriptionRef.get(state).pipe(
          Effect.map((permissions) => pullRequestRoutingPermissionFor(entry, permissions)),
        );
      }),
      changes: SubscriptionRef.changes(state),
      set: Effect.fn("PullRequestRoutingPermissions.set")(function (entry, permission) {
        if (pullRequestRoutingConnectionKey(entry) === null)
          return Effect.fail(
            new ConnectionBlockedError({
              reason: "configuration",
              ...translatableDetail(
                msg("This environment does not have a saved connection endpoint."),
              ),
            }),
          );
        return update(
          (current) => grantPullRequestRoutingPermission(current, entry, permission) ?? current,
        );
      }),
      forget: Effect.fn("PullRequestRoutingPermissions.forget")(function (environmentId) {
        return update((current) =>
          current.some((permission) => permission.environmentId === environmentId)
            ? current.filter((permission) => permission.environmentId !== environmentId)
            : current,
        );
      }),
    });
  },
);
