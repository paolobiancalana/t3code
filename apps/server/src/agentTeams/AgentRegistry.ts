import {
  AgentProfile,
  AgentProfileRevision,
  AgentTeam,
  AgentTeamId,
  TeamAgent,
  TeamAgentId,
} from "@t3tools/contracts/agentProfile";
import {
  IsoDateTime,
  PositiveInt,
  ProviderThreadId,
  ThreadId,
  TrimmedNonEmptyString,
} from "@t3tools/contracts/baseSchemas";
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import { ORCHESTRATION_V2_HANDOFF_BLOCKING_RUN_STATUSES } from "@t3tools/contracts/orchestrationV2";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import * as SqlClient from "effect/sql/SqlClient";
import * as SqlSchema from "effect/sql/SqlSchema";

const rejections = {
  project_missing: "The project is unavailable.",
  team_missing: "The agent team does not exist.",
  team_exists: "The agent team already exists.",
  agent_exists: "The agent already exists.",
  agent_unavailable: "The agent is missing or retired.",
  invalid_manager: "The manager must be a different active agent in the same team.",
  root_exists: "The team already has a root agent.",
  revision_conflict: "The profile revision changed. Read the current revision and retry.",
  thread_ineligible: "The thread must be an idle primary thread in the team's project.",
  thread_bound: "The agent or thread already has a different association.",
  thread_busy: "The thread has unfinished work or a pending request.",
  profile_unavailable: "The agent profile is unavailable or blocked.",
  fresh_context_required: "Use /clear to apply the agent association in a new conversation.",
} as const;

export class AgentRegistryRejected extends Schema.TaggedError<AgentRegistryRejected>()(
  "AgentRegistryRejected",
  { reason: Schema.Literals(Object.keys(rejections) as Array<keyof typeof rejections>) },
) {
  override get message(): string {
    return rejections[this.reason];
  }
}

export class AgentRegistryStorageError extends Schema.TaggedError<AgentRegistryStorageError>()(
  "AgentRegistryStorageError",
  { cause: Schema.Defect() },
) {
  override get message(): string {
    return "Could not read or write the agent registry.";
  }
}

const CreateAgent = Schema.Struct({
  id: TeamAgentId,
  teamId: AgentTeamId,
  name: TrimmedNonEmptyString,
  managerId: Schema.NullOr(TeamAgentId),
  profile: AgentProfile,
});
const ReviseProfile = Schema.Struct({
  agentId: TeamAgentId,
  expectedRevision: PositiveInt,
  profile: AgentProfile,
});
const RevisionKey = Schema.Struct({ agentId: TeamAgentId, revision: PositiveInt });
interface ProviderThreadProfileInput {
  readonly threadId: ThreadId;
  readonly providerThreadId: ProviderThreadId;
  readonly hasNativeConversation: boolean;
  readonly claimedRevision?: typeof RevisionKey.Type;
}
interface ResolvedProviderThreadProfile {
  readonly revision: AgentProfileRevision;
  readonly needsPin: boolean;
}
interface PinProviderThreadProfileInput {
  readonly threadId: ThreadId;
  readonly providerThreadId: ProviderThreadId;
  readonly revision: typeof RevisionKey.Type;
}
const ProfileJson = Schema.fromJsonString(AgentProfile);
const RevisionRow = Schema.Struct({ ...AgentProfileRevision.fields, profile: ProfileJson });

type RegistryError = AgentRegistryRejected | AgentRegistryStorageError;
type ActorId = typeof TrimmedNonEmptyString.Type;
export type AgentToolGrants = Pick<AgentProfile, "nativeTools" | "teamMcpServers">;

const noToolGrants: AgentToolGrants = { nativeTools: [], teamMcpServers: [] };

export const renderProfileInstructions = (profile: AgentProfile): string =>
  [
    profile.instructions,
    ...(profile.projectContext?.text ? [`Project context:\n${profile.projectContext.text}`] : []),
    ...(profile.teamContext?.text ? [`Team context:\n${profile.teamContext.text}`] : []),
  ].join("\n\n");

export class AgentRegistry extends Context.Service<
  AgentRegistry,
  {
    readonly createTeam: (input: AgentTeam) => Effect.Effect<AgentTeam, RegistryError>;
    readonly createAgent: (
      input: typeof CreateAgent.Type,
      actorId: ActorId,
    ) => Effect.Effect<TeamAgent, RegistryError>;
    readonly getAgent: (
      agentId: TeamAgentId,
    ) => Effect.Effect<Option.Option<TeamAgent>, AgentRegistryStorageError>;
    readonly getRevision: (
      key: typeof RevisionKey.Type,
    ) => Effect.Effect<Option.Option<AgentProfileRevision>, AgentRegistryStorageError>;
    readonly reviseProfile: (
      input: typeof ReviseProfile.Type,
      actorId: ActorId,
    ) => Effect.Effect<AgentProfileRevision, RegistryError>;
    readonly adoptThread: (
      agentId: TeamAgentId,
      threadId: ThreadId,
    ) => Effect.Effect<TeamAgent, RegistryError>;
    readonly releaseThread: (
      agentId: TeamAgentId,
      expectedThreadId: ThreadId,
    ) => Effect.Effect<TeamAgent, RegistryError>;
    readonly resolveProviderThreadProfile: (
      input: ProviderThreadProfileInput,
    ) => Effect.Effect<Option.Option<ResolvedProviderThreadProfile>, RegistryError>;
    readonly pinProviderThreadProfile: (
      input: PinProviderThreadProfileInput,
    ) => Effect.Effect<void, RegistryError>;
    readonly getThreadToolGrants: (
      threadId: ThreadId,
    ) => Effect.Effect<AgentToolGrants | undefined, AgentRegistryStorageError>;
    readonly hasThreadBinding: (
      threadId: ThreadId,
    ) => Effect.Effect<boolean, AgentRegistryStorageError>;
  }
>()("t3/agentTeams/AgentRegistry") {}

const storageError = (cause: unknown) => new AgentRegistryStorageError({ cause });
const isRegistryRejection = Schema.is(AgentRegistryRejected);
const registryError = (cause: unknown) =>
  isRegistryRejection(cause) ? cause : storageError(cause);

const make = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  const encodeProfile = Schema.encodeEffect(ProfileJson);

  const findAgent = SqlSchema.findOneOption({
    Request: TeamAgentId,
    Result: TeamAgent,
    execute: (agentId) => sql`
      SELECT id, team_id AS "teamId", name, manager_id AS "managerId",
        thread_id AS "threadId", current_revision AS "currentRevision", retired_at AS "retiredAt"
      FROM team_agents WHERE id = ${agentId}
    `,
  });
  const findTeam = SqlSchema.findOneOption({
    Request: AgentTeamId,
    Result: AgentTeam,
    execute: (teamId) => sql`
      SELECT team.id, team.project_id AS "projectId", team.name
      FROM agent_teams AS team JOIN projection_projects AS project ON project.project_id = team.project_id
      WHERE team.id = ${teamId} AND project.deleted_at IS NULL
    `,
  });
  const findRevision = SqlSchema.findOneOption({
    Request: RevisionKey,
    Result: RevisionRow,
    execute: ({ agentId, revision }) => sql`
      SELECT agent_id AS "agentId", revision, profile_json AS "profile",
        created_at AS "createdAt", created_by AS "createdBy"
      FROM agent_profile_revisions WHERE agent_id = ${agentId} AND revision = ${revision}
    `,
  });
  const findProviderThreadProfile = SqlSchema.findOneOption({
    Request: Schema.Struct({
      threadId: ThreadId,
      providerThreadId: ProviderThreadId,
      claimedRevision: Schema.NullOr(PositiveInt),
    }),
    Result: Schema.Struct({
      agentId: Schema.NullOr(TeamAgentId),
      pinnedAgentId: Schema.NullOr(TeamAgentId),
      revision: Schema.NullOr(PositiveInt),
      profile: Schema.NullOr(ProfileJson),
      createdAt: Schema.NullOr(IsoDateTime),
      createdBy: Schema.NullOr(TrimmedNonEmptyString),
    }),
    execute: ({ threadId, providerThreadId, claimedRevision }) => sql`
      SELECT agent.id AS "agentId", pinned.agent_id AS "pinnedAgentId", saved.revision,
        saved.profile_json AS "profile", saved.created_at AS "createdAt", saved.created_by AS "createdBy"
      FROM (SELECT ${threadId} AS thread_id) AS target
      LEFT JOIN team_agents AS agent ON agent.thread_id = target.thread_id
      LEFT JOIN agent_provider_thread_profiles AS pinned ON pinned.provider_thread_id = ${providerThreadId}
      LEFT JOIN agent_teams AS team ON team.id = agent.team_id
      LEFT JOIN projection_projects AS project ON project.project_id = team.project_id AND project.deleted_at IS NULL
      LEFT JOIN orchestration_v2_projection_threads AS thread ON thread.thread_id = agent.thread_id
      LEFT JOIN agent_profile_revisions AS saved
        ON saved.agent_id = agent.id AND saved.revision = COALESCE(pinned.revision, ${claimedRevision}, agent.current_revision)
        AND project.project_id = thread.project_id
        AND thread.archived_at IS NULL AND thread.deleted_at IS NULL AND agent.retired_at IS NULL
      WHERE agent.id IS NOT NULL OR pinned.agent_id IS NOT NULL
    `,
  });

  const findThreadToolProfile = SqlSchema.findOneOption({
    Request: ThreadId,
    Result: Schema.Struct({ profile: Schema.NullOr(ProfileJson) }),
    execute: (threadId) => sql`
      SELECT saved.profile_json AS profile
      FROM team_agents AS agent
      LEFT JOIN agent_teams AS team ON team.id = agent.team_id
      LEFT JOIN projection_projects AS project ON project.project_id = team.project_id AND project.deleted_at IS NULL
      LEFT JOIN orchestration_v2_projection_threads AS thread ON thread.thread_id = agent.thread_id
      LEFT JOIN agent_profile_revisions AS saved
        ON saved.agent_id = agent.id AND saved.revision = agent.current_revision
        AND project.project_id = thread.project_id
        AND thread.archived_at IS NULL AND thread.deleted_at IS NULL AND agent.retired_at IS NULL
      WHERE agent.thread_id = ${threadId}
    `,
  });

  const requireActiveAgent = Effect.fn("AgentRegistry.requireActiveAgent")(function* (
    agentId: TeamAgentId,
  ) {
    const agent = yield* findAgent(agentId);
    if (Option.isNone(agent) || agent.value.retiredAt !== null) {
      return yield* new AgentRegistryRejected({ reason: "agent_unavailable" });
    }
    return agent.value;
  });
  const requireTeam = Effect.fn("AgentRegistry.requireTeam")(function* (teamId: AgentTeamId) {
    const team = yield* findTeam(teamId);
    if (Option.isNone(team)) {
      return yield* new AgentRegistryRejected({ reason: "team_missing" });
    }
    return team.value;
  });
  const insertRevision = Effect.fn("AgentRegistry.insertRevision")(function* (
    agentId: TeamAgentId,
    revision: number,
    profile: AgentProfile,
    actorId: ActorId,
  ) {
    const profileJson = yield* encodeProfile(profile);
    const createdAt = DateTime.formatIso(yield* DateTime.now);
    yield* sql`
      INSERT INTO agent_profile_revisions (agent_id, revision, profile_json, created_at, created_by)
      VALUES (${agentId}, ${revision}, ${profileJson}, ${createdAt}, ${actorId})
    `;
    return { agentId, revision, profile, createdAt, createdBy: actorId };
  });
  const unfinishedWork = (threadId: ThreadId) => sql`
    SELECT 1 FROM orchestration_v2_projection_runs
    WHERE thread_id = ${threadId}
      AND status IN ${sql.in(ORCHESTRATION_V2_HANDOFF_BLOCKING_RUN_STATUSES)}
    UNION ALL
    SELECT 1 FROM orchestration_v2_projection_runtime_requests
    WHERE thread_id = ${threadId} AND status = 'pending'
    UNION ALL
    SELECT 1 FROM agent_assignments WHERE thread_id = ${threadId} AND settled_at IS NULL
  `;

  const createTeam = Effect.fn("AgentRegistry.createTeam")(
    function* (input: AgentTeam) {
      const projects = yield* sql`
        SELECT 1 FROM projection_projects
        WHERE project_id = ${input.projectId} AND deleted_at IS NULL
      `;
      if (projects.length === 0) {
        return yield* new AgentRegistryRejected({ reason: "project_missing" });
      }
      const inserted = yield* sql`
        INSERT INTO agent_teams (id, project_id, name) VALUES (${input.id}, ${input.projectId}, ${input.name})
        ON CONFLICT (id) DO NOTHING RETURNING id
      `;
      if (inserted.length === 0) {
        return yield* new AgentRegistryRejected({ reason: "team_exists" });
      }
      return input;
    },
    sql.withTransaction,
    Effect.mapError(registryError),
  );
  const createAgent = Effect.fn("AgentRegistry.createAgent")(
    function* (input: typeof CreateAgent.Type, actorId: ActorId) {
      const { id, teamId, name, managerId, profile } = input;
      yield* requireTeam(teamId);
      if (managerId === null) {
        const roots = yield* sql`
          SELECT 1 FROM team_agents WHERE team_id = ${teamId} AND manager_id IS NULL
        `;
        if (roots.length > 0) {
          return yield* new AgentRegistryRejected({ reason: "root_exists" });
        }
      } else {
        const manager = yield* findAgent(managerId);
        if (
          id === managerId ||
          Option.isNone(manager) ||
          manager.value.teamId !== teamId ||
          manager.value.retiredAt !== null
        ) {
          return yield* new AgentRegistryRejected({ reason: "invalid_manager" });
        }
      }
      const inserted = yield* sql`
        INSERT INTO team_agents (id, team_id, name, manager_id, current_revision)
        VALUES (${id}, ${teamId}, ${name}, ${managerId}, 1)
        ON CONFLICT (id) DO NOTHING RETURNING id
      `;
      if (inserted.length === 0) {
        return yield* new AgentRegistryRejected({ reason: "agent_exists" });
      }
      yield* insertRevision(id, 1, profile, actorId);
      return { id, teamId, name, managerId, threadId: null, currentRevision: 1, retiredAt: null };
    },
    sql.withTransaction,
    Effect.mapError(registryError),
  );
  const reviseProfile = Effect.fn("AgentRegistry.reviseProfile")(
    function* (
      { agentId, expectedRevision, profile }: typeof ReviseProfile.Type,
      actorId: ActorId,
    ) {
      yield* requireActiveAgent(agentId);
      const revision = expectedRevision + 1;
      const updated = yield* sql`
        UPDATE team_agents SET current_revision = ${revision}
        WHERE id = ${agentId} AND current_revision = ${expectedRevision}
        RETURNING id
      `;
      if (updated.length === 0) {
        return yield* new AgentRegistryRejected({ reason: "revision_conflict" });
      }
      return yield* insertRevision(agentId, revision, profile, actorId);
    },
    sql.withTransaction,
    Effect.mapError(registryError),
  );
  const adoptThread = Effect.fn("AgentRegistry.adoptThread")(
    function* (agentId: TeamAgentId, threadId: ThreadId) {
      const agent = yield* requireActiveAgent(agentId);
      if (agent.threadId === threadId) return agent;
      if (agent.threadId !== null) {
        return yield* new AgentRegistryRejected({ reason: "thread_bound" });
      }
      const team = yield* requireTeam(agent.teamId);
      const eligible = yield* sql`
        SELECT 1 FROM orchestration_v2_projection_threads AS thread
        WHERE thread.thread_id = ${threadId}
          AND thread.project_id = ${team.projectId}
          AND thread.archived_at IS NULL AND thread.deleted_at IS NULL
          AND json_extract(thread.payload_json, '$.lineage.relationshipToParent') IS NULL
          AND json_extract(thread.payload_json, '$.delegatedFrom') IS NULL
          AND NOT EXISTS (${unfinishedWork(threadId)})
      `;
      if (eligible.length === 0) {
        return yield* new AgentRegistryRejected({ reason: "thread_ineligible" });
      }
      const bound = yield* sql`
        SELECT 1 FROM team_agents WHERE thread_id = ${threadId}
      `;
      if (bound.length > 0) {
        return yield* new AgentRegistryRejected({ reason: "thread_bound" });
      }
      yield* sql`UPDATE team_agents SET thread_id = ${threadId} WHERE id = ${agentId}`;
      return { ...agent, threadId };
    },
    sql.withTransaction,
    Effect.mapError(registryError),
  );
  const releaseThread = Effect.fn("AgentRegistry.releaseThread")(
    function* (agentId: TeamAgentId, expectedThreadId: ThreadId) {
      const agent = yield* requireActiveAgent(agentId);
      if (agent.threadId === null) return agent;
      if (agent.threadId !== expectedThreadId) {
        return yield* new AgentRegistryRejected({ reason: "thread_bound" });
      }
      const active = yield* sql`SELECT 1 WHERE EXISTS (${unfinishedWork(expectedThreadId)})`;
      if (active.length > 0) {
        return yield* new AgentRegistryRejected({ reason: "thread_busy" });
      }
      yield* sql`UPDATE team_agents SET thread_id = NULL WHERE id = ${agentId}`;
      return { ...agent, threadId: null };
    },
    sql.withTransaction,
    Effect.mapError(registryError),
  );
  const resolveProviderThreadProfile = Effect.fn("AgentRegistry.resolveProviderThreadProfile")(
    function* (input: ProviderThreadProfileInput) {
      const row = yield* findProviderThreadProfile({
        threadId: input.threadId,
        providerThreadId: input.providerThreadId,
        claimedRevision: input.claimedRevision?.revision ?? null,
      });
      if (Option.isNone(row)) {
        return input.claimedRevision === undefined
          ? Option.none()
          : yield* new AgentRegistryRejected({ reason: "profile_unavailable" });
      }
      const saved = row.value;
      if (
        saved.pinnedAgentId === null
          ? input.hasNativeConversation
          : saved.pinnedAgentId !== saved.agentId
      ) {
        return yield* new AgentRegistryRejected({ reason: "fresh_context_required" });
      }
      if (
        saved.agentId === null ||
        saved.revision === null ||
        saved.profile === null ||
        saved.createdAt === null ||
        saved.createdBy === null ||
        (input.claimedRevision !== undefined &&
          (saved.agentId !== input.claimedRevision.agentId ||
            saved.revision !== input.claimedRevision.revision))
      ) {
        return yield* new AgentRegistryRejected({ reason: "profile_unavailable" });
      }
      return Option.some({
        needsPin: saved.pinnedAgentId === null,
        revision: {
          agentId: saved.agentId,
          revision: saved.revision,
          profile: saved.profile,
          createdAt: saved.createdAt,
          createdBy: saved.createdBy,
        } satisfies AgentProfileRevision,
      });
    },
    NodeSqliteClient.readOnly,
    Effect.mapError(registryError),
  );
  const pinProviderThreadProfile = Effect.fn("AgentRegistry.pinProviderThreadProfile")(function* ({
    threadId,
    providerThreadId,
    revision: { agentId, revision },
  }: PinProviderThreadProfileInput) {
    const rows = yield* sql`
        INSERT INTO agent_provider_thread_profiles (provider_thread_id, agent_id, revision)
        SELECT ${providerThreadId}, agent.id, ${revision}
        FROM team_agents AS agent
        JOIN agent_teams AS team ON team.id = agent.team_id
        JOIN projection_projects AS project ON project.project_id = team.project_id
        JOIN orchestration_v2_projection_threads AS thread ON thread.thread_id = agent.thread_id
        WHERE agent.id = ${agentId} AND thread.thread_id = ${threadId}
          AND agent.retired_at IS NULL AND project.deleted_at IS NULL
          AND thread.project_id = team.project_id
          AND thread.archived_at IS NULL AND thread.deleted_at IS NULL
        ON CONFLICT (provider_thread_id) DO UPDATE SET revision = excluded.revision
          WHERE agent_provider_thread_profiles.agent_id = excluded.agent_id
            AND agent_provider_thread_profiles.revision = excluded.revision
        RETURNING provider_thread_id
      `;
    if (rows.length === 0) {
      return yield* new AgentRegistryRejected({ reason: "profile_unavailable" });
    }
  }, Effect.mapError(registryError));

  return AgentRegistry.of({
    createTeam,
    createAgent,
    getAgent: Effect.fn("AgentRegistry.getAgent")(findAgent, Effect.mapError(storageError)),
    getRevision: Effect.fn("AgentRegistry.getRevision")(
      findRevision,
      Effect.mapError(storageError),
    ),
    reviseProfile,
    adoptThread,
    releaseThread,
    resolveProviderThreadProfile,
    pinProviderThreadProfile,
    getThreadToolGrants: Effect.fn("AgentRegistry.getThreadToolGrants")(function* (threadId) {
      const row = yield* NodeSqliteClient.readOnly(findThreadToolProfile(threadId));
      if (Option.isNone(row)) return undefined;
      const profile = row.value.profile;
      return profile === null
        ? noToolGrants
        : { nativeTools: profile.nativeTools, teamMcpServers: profile.teamMcpServers };
    }, Effect.mapError(storageError)),
    hasThreadBinding: Effect.fn("AgentRegistry.hasThreadBinding")(function* (threadId) {
      const rows = yield* sql`SELECT 1 FROM team_agents WHERE thread_id = ${threadId}`;
      return rows.length > 0;
    }, Effect.mapError(storageError)),
  });
});

export const layer = Layer.effect(AgentRegistry, make);

export const readThreadToolGrants = (
  registry: Option.Option<AgentRegistry["Service"]>,
  threadId: ThreadId,
) =>
  Option.isSome(registry)
    ? registry.value.getThreadToolGrants(threadId).pipe(
        Effect.tapError((cause) => Effect.logWarning("Could not read agent tool grants", cause)),
        Effect.orElseSucceed(() => noToolGrants),
      )
    : Effect.undefined;
