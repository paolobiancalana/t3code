import { AgentTeamId, TeamAgentId, type AgentProfile } from "@t3tools/contracts/agentProfile";
import { ProjectId, ProviderThreadId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Result from "effect/Result";
import * as SqlClient from "effect/sql/SqlClient";

import * as Sqlite from "../persistence/Sqlite.ts";
import * as AgentRegistry from "./AgentRegistry.ts";

const projectId = ProjectId.make("project");
const otherProjectId = ProjectId.make("other-project");
const teamId = AgentTeamId.make("team");
const otherTeamId = AgentTeamId.make("other-team");
const agentId = TeamAgentId.make("lead");
const memberId = TeamAgentId.make("member");
const threadId = ThreadId.make("agent-thread");
const otherThreadId = ThreadId.make("other-thread");
const profile: AgentProfile = {
  instructions: "Review the patch against its acceptance criteria.",
  instructionRequirement: "application",
  modelSelection: { instanceId: ProviderInstanceId.make("codex"), model: "test-model" },
  humanChannel: "manager",
  outputMode: "structured",
  nativeTools: ["t3_submit_output"],
  teamMcpServers: [],
};

const insertProject = Effect.fn("AgentRegistryTest.insertProject")(function* (id: ProjectId) {
  const sql = yield* SqlClient.SqlClient;
  yield* sql`
    INSERT INTO projection_projects
      (project_id, title, workspace_root, scripts_json, created_at, updated_at)
    VALUES (${id}, ${id}, ${`/work/${id}`}, '[]', '2026-01-01', '2026-01-01')
  `;
});

it.effect("serializes revision updates and retains the profile after reopening SQLite", () =>
  Effect.gen(function* () {
    const directory = yield* (yield* FileSystem.FileSystem).makeTempDirectoryScoped();
    const path = (yield* Path.Path).join(directory, "statev2.sqlite");
    const registryLayer = AgentRegistry.layer.pipe(Layer.provideMerge(Sqlite.layerFromPath(path)));
    yield* Effect.gen(function* () {
      yield* insertProject(projectId);
      const registry = yield* AgentRegistry.AgentRegistry;
      yield* registry.createTeam({ id: teamId, projectId, name: "Review" });
      yield* registry.createAgent(
        { id: agentId, teamId, name: "Lead", managerId: null, profile },
        "owner",
      );
      const updates = yield* Effect.forEach(
        ["Review tests.", "Review the migration."],
        (instructions) =>
          Effect.result(
            registry.reviseProfile(
              { agentId, expectedRevision: 1, profile: { ...profile, instructions } },
              "manager",
            ),
          ),
        { concurrency: 2 },
      );
      const accepted = updates.filter(Result.isSuccess);
      const rejected = updates.filter(Result.isFailure);
      assert.deepEqual(
        accepted.map((result) => result.success.revision),
        [2],
      );
      assert.deepEqual(
        rejected.map((result) => result.failure),
        [new AgentRegistry.AgentRegistryRejected({ reason: "revision_conflict" })],
      );
    }).pipe(Effect.provide(registryLayer));

    yield* Effect.gen(function* () {
      const registry = yield* AgentRegistry.AgentRegistry;
      const agent = Option.getOrThrow(yield* registry.getAgent(agentId));
      const first = Option.getOrThrow(yield* registry.getRevision({ agentId, revision: 1 }));
      const current = Option.getOrThrow(
        yield* registry.getRevision({ agentId, revision: agent.currentRevision }),
      );
      assert.equal(agent.currentRevision, 2);
      assert.deepEqual(first.profile, profile);
      assert.equal(first.createdBy, "owner");
      assert.equal(current.createdBy, "manager");
      assert.isTrue(Option.isNone(yield* registry.getRevision({ agentId, revision: 3 })));
    }).pipe(Effect.provide(registryLayer));
  }).pipe(Effect.provide(NodeServices.layer)),
);

it.effect("protects the team tree and only adopts an unclaimed idle thread in the project", () =>
  Effect.gen(function* () {
    yield* insertProject(projectId);
    yield* insertProject(otherProjectId);
    const sql = yield* SqlClient.SqlClient;
    yield* sql`
      INSERT INTO orchestration_v2_projection_threads
        (thread_id, project_id, title, default_provider, provider_instance_id, runtime_mode,
          interaction_mode, created_at, updated_at, payload_json)
      VALUES
        (${threadId}, ${projectId}, 'Idle', 'codex', 'codex', 'auto', 'default', '2026-01-01', '2026-01-01', '{}'),
        (${otherThreadId}, ${otherProjectId}, 'Other', 'codex', 'codex', 'auto', 'default', '2026-01-01', '2026-01-01', '{}')
    `;
    yield* sql`
      INSERT INTO orchestration_v2_projection_runs
        (run_id, thread_id, ordinal, provider, status, requested_at, payload_json)
      VALUES ('queued-run', ${threadId}, 1, 'codex', 'queued', '2026-01-01', '{}')
    `;

    const registry = yield* AgentRegistry.AgentRegistry;
    yield* registry.createTeam({ id: teamId, projectId, name: "Review" });
    yield* registry.createTeam({ id: otherTeamId, projectId: otherProjectId, name: "Other" });
    yield* registry.createAgent(
      { id: agentId, teamId, name: "Lead", managerId: null, profile },
      "owner",
    );
    const member = { id: memberId, teamId, name: "Member", managerId: agentId, profile };
    const invalidManager = new AgentRegistry.AgentRegistryRejected({ reason: "invalid_manager" });
    for (const invalid of [
      { ...member, managerId: memberId },
      { ...member, teamId: otherTeamId },
    ]) {
      assert.deepEqual(yield* Effect.flip(registry.createAgent(invalid, "owner")), invalidManager);
    }
    yield* registry.createAgent(member, "owner");
    const ineligible = new AgentRegistry.AgentRegistryRejected({ reason: "thread_ineligible" });
    assert.deepEqual(yield* Effect.flip(registry.adoptThread(agentId, threadId)), ineligible);
    assert.deepEqual(yield* Effect.flip(registry.adoptThread(agentId, otherThreadId)), ineligible);
    yield* sql`UPDATE orchestration_v2_projection_runs SET status = 'completed' WHERE run_id = 'queued-run'`;
    yield* sql`
      INSERT INTO orchestration_v2_projection_runtime_requests
        (runtime_request_id, thread_id, node_id, kind, status, created_at, payload_json)
      VALUES ('open-request', ${threadId}, 'request-node', 'user_input', 'pending', '2026-01-01', '{}')
    `;
    assert.deepEqual(yield* Effect.flip(registry.adoptThread(agentId, threadId)), ineligible);
    yield* sql`UPDATE orchestration_v2_projection_runtime_requests SET status = 'resolved' WHERE runtime_request_id = 'open-request'`;
    assert.equal((yield* registry.adoptThread(agentId, threadId)).threadId, threadId);
    assert.equal((yield* registry.adoptThread(agentId, threadId)).threadId, threadId);
    assert.deepEqual(
      yield* Effect.flip(registry.adoptThread(memberId, threadId)),
      new AgentRegistry.AgentRegistryRejected({ reason: "thread_bound" }),
    );
    yield* sql`UPDATE orchestration_v2_projection_runtime_requests SET status = 'pending' WHERE runtime_request_id = 'open-request'`;
    assert.deepEqual(
      yield* Effect.flip(registry.releaseThread(agentId, threadId)),
      new AgentRegistry.AgentRegistryRejected({ reason: "thread_busy" }),
    );
    yield* sql`UPDATE orchestration_v2_projection_runtime_requests SET status = 'resolved' WHERE runtime_request_id = 'open-request'`;
    assert.isNull((yield* registry.releaseThread(agentId, threadId)).threadId);
    assert.equal((yield* registry.adoptThread(memberId, threadId)).threadId, threadId);
  }).pipe(Effect.provide(AgentRegistry.layer.pipe(Layer.provideMerge(Sqlite.layerMemory)))),
);

it.effect("resolves thread profiles with moved thread and pinned revision handling", () =>
  Effect.gen(function* () {
    yield* insertProject(projectId);
    yield* insertProject(otherProjectId);
    const sql = yield* SqlClient.SqlClient;
    const unassociatedThreadId = ThreadId.make("unassociated-thread");

    yield* sql`
      INSERT INTO orchestration_v2_projection_threads
        (thread_id, project_id, title, default_provider, provider_instance_id, runtime_mode,
          interaction_mode, created_at, updated_at, payload_json)
      VALUES
        (${threadId}, ${projectId}, 'Active', 'codex', 'codex', 'auto', 'default', '2026-01-01', '2026-01-01', '{}'),
        (${unassociatedThreadId}, ${projectId}, 'Unassociated', 'codex', 'codex', 'auto', 'default', '2026-01-01', '2026-01-01', '{}')
    `;

    const registry = yield* AgentRegistry.AgentRegistry;
    yield* registry.createTeam({ id: teamId, projectId, name: "Review" });
    yield* registry.createAgent(
      { id: agentId, teamId, name: "Lead", managerId: null, profile },
      "owner",
    );

    yield* registry.adoptThread(agentId, threadId);
    const conversation = {
      threadId,
      providerThreadId: ProviderThreadId.make("agent-native-conversation"),
      hasNativeConversation: false,
    };
    const freshContextRequired = new AgentRegistry.AgentRegistryRejected({
      reason: "fresh_context_required",
    });
    assert.deepEqual(
      yield* Effect.flip(
        registry.resolveProviderThreadProfile({ ...conversation, hasNativeConversation: true }),
      ),
      freshContextRequired,
    );
    const first = Option.getOrThrow(yield* registry.resolveProviderThreadProfile(conversation));
    assert.equal(first.revision.revision, 1);
    assert.isTrue(first.needsPin);
    yield* registry.pinProviderThreadProfile({ ...conversation, revision: first.revision });
    yield* registry.reviseProfile(
      { agentId, expectedRevision: 1, profile: { ...profile, instructions: "Second version." } },
      "updater",
    );

    assert.isTrue(
      Option.isNone(
        yield* registry.resolveProviderThreadProfile({
          ...conversation,
          threadId: unassociatedThreadId,
          providerThreadId: ProviderThreadId.make("unassociated-conversation"),
        }),
      ),
    );

    const unavailable = new AgentRegistry.AgentRegistryRejected({ reason: "profile_unavailable" });
    const resumed = { ...conversation, hasNativeConversation: true };
    const pinned = Option.getOrThrow(
      yield* registry.resolveProviderThreadProfile(resumed),
    ).revision;
    assert.equal(pinned.revision, 1);
    assert.deepEqual(pinned.profile, profile);
    assert.equal(pinned.createdBy, "owner");
    const cleared = {
      ...conversation,
      providerThreadId: ProviderThreadId.make("cleared-native-conversation"),
    };
    const current = Option.getOrThrow(
      yield* registry.resolveProviderThreadProfile(cleared),
    ).revision;
    assert.equal(current.revision, 2);
    assert.equal(current.profile.instructions, "Second version.");
    assert.equal(current.createdBy, "updater");
    const repin = yield* Effect.flip(
      registry.pinProviderThreadProfile({ ...conversation, revision: current }),
    );
    assert.deepEqual(repin, unavailable);

    yield* registry.releaseThread(agentId, threadId);
    assert.deepEqual(
      yield* Effect.flip(
        registry.resolveProviderThreadProfile({ ...conversation, hasNativeConversation: true }),
      ),
      freshContextRequired,
    );
    yield* registry.adoptThread(agentId, threadId);

    assert.isTrue(
      Result.isFailure(
        yield* Effect.result(
          sql`UPDATE orchestration_v2_projection_threads SET project_id = ${otherProjectId} WHERE thread_id = ${threadId}`,
        ),
      ),
    );
    yield* sql`UPDATE agent_teams SET project_id = ${otherProjectId} WHERE id = ${teamId}`;
    assert.deepEqual(
      yield* Effect.flip(registry.resolveProviderThreadProfile(resumed)),
      unavailable,
    );
    yield* sql`UPDATE agent_teams SET project_id = ${projectId} WHERE id = ${teamId}`;

    yield* sql`UPDATE orchestration_v2_projection_threads SET archived_at = '2026-01-02' WHERE thread_id = ${threadId}`;
    assert.deepEqual(
      yield* Effect.flip(registry.resolveProviderThreadProfile(resumed)),
      unavailable,
    );

    yield* sql`UPDATE orchestration_v2_projection_threads SET archived_at = NULL, deleted_at = '2026-01-02' WHERE thread_id = ${threadId}`;
    assert.deepEqual(
      yield* Effect.flip(registry.resolveProviderThreadProfile(resumed)),
      unavailable,
    );
  }).pipe(Effect.provide(AgentRegistry.layer.pipe(Layer.provideMerge(Sqlite.layerMemory)))),
);
