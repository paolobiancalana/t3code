import {
  AgentAssignmentId,
  AgentAssignmentSuspensionId,
  type AgentCandidateAttestation,
  AgentTaskId,
} from "@t3tools/contracts/agentAssignment";
import { AgentTeamId, TeamAgentId, type AgentProfile } from "@t3tools/contracts/agentProfile";
import { ProjectId, ProviderThreadId, RunId, ThreadId } from "@t3tools/contracts/baseSchemas";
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
import * as AgentAssignments from "./AgentAssignments.ts";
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
    assert.deepEqual(yield* registry.getThreadToolGrants(threadId), {
      nativeTools: ["t3_submit_output"],
      teamMcpServers: [],
    });
    assert.isUndefined(yield* registry.getThreadToolGrants(otherThreadId));
    yield* registry.reviseProfile(
      {
        agentId,
        expectedRevision: 1,
        profile: { ...profile, nativeTools: [], teamMcpServers: ["project-docs"] },
      },
      "owner",
    );
    assert.deepEqual(yield* registry.getThreadToolGrants(threadId), {
      nativeTools: [],
      teamMcpServers: ["project-docs"],
    });
    yield* sql`UPDATE orchestration_v2_projection_threads SET archived_at = '2026-01-02' WHERE thread_id = ${threadId}`;
    assert.deepEqual(yield* registry.getThreadToolGrants(threadId), {
      nativeTools: [],
      teamMcpServers: [],
    });
    yield* sql`UPDATE orchestration_v2_projection_threads SET archived_at = NULL WHERE thread_id = ${threadId}`;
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

it.effect(
  "recovers an exclusive agent assignment and unlocks its dependents after settlement",
  () =>
    Effect.gen(function* () {
      const directory = yield* (yield* FileSystem.FileSystem).makeTempDirectoryScoped();
      const databasePath = (yield* Path.Path).join(directory, "statev2.sqlite");
      const agentLayer = Layer.merge(AgentRegistry.layer, AgentAssignments.layer).pipe(
        Layer.provideMerge(Sqlite.layerFromPath(databasePath)),
      );
      const repository = `/work/${projectId}`;
      const predecessor = {
        id: AgentTaskId.make("predecessor"),
        teamId,
        title: "Implement",
        writeRepository: repository,
        predecessors: [],
      };
      const successor = {
        id: AgentTaskId.make("successor"),
        teamId,
        title: "Review",
        writeRepository: null,
        predecessors: [predecessor.id],
        delivery: {
          version: 1 as const,
          inputSchema: {},
          input: null,
          resultSchema: { type: "object" },
        },
      };
      const competing = { ...predecessor, id: AgentTaskId.make("competing") };
      const selectedModel = {
        instanceId: ProviderInstanceId.make("claude"),
        model: "test-model",
        options: [{ id: "effort", value: "high" }],
      };
      const initialClaims = [
        {
          id: AgentAssignmentId.make("first"),
          taskId: predecessor.id,
          agentId,
          assignedBy: "manager",
        },
        {
          id: AgentAssignmentId.make("second"),
          taskId: predecessor.id,
          agentId: memberId,
          assignedBy: "manager",
        },
      ];
      const reject = (reason: AgentAssignments.AgentAssignmentRejected["reason"]) =>
        new AgentAssignments.AgentAssignmentRejected({ reason });
      const pendingRequest = {
        ...initialClaims[0]!,
        id: AgentAssignmentId.make("pending-quota"),
        taskId: competing.id,
        priority: "ordinary",
      } as const;
      const cancelledRequest = { ...pendingRequest, id: AgentAssignmentId.make("cancelled-quota") };
      const waitCapacity = {
        instanceId: profile.modelSelection.instanceId,
        model: profile.modelSelection.model,
        band: "paused",
        reason: "quota_ceiling",
        nextCheckAt: "2026-01-03T00:00:00.000Z",
      } as const;

      const { winner, pending, cancelled } = yield* Effect.gen(function* () {
        const registry = yield* AgentRegistry.AgentRegistry;
        const assignments = yield* AgentAssignments.AgentAssignments;
        const sql = yield* SqlClient.SqlClient;
        yield* insertProject(projectId);
        yield* sql`
        INSERT INTO orchestration_v2_projection_threads
          (thread_id, project_id, title, default_provider, provider_instance_id, runtime_mode,
            interaction_mode, created_at, updated_at, payload_json)
        VALUES
          (${threadId}, ${projectId}, 'Lead', 'codex', 'codex', 'auto', 'default', '2026-01-01', '2026-01-01', '{}'),
          (${otherThreadId}, ${projectId}, 'Member', 'codex', 'codex', 'auto', 'default', '2026-01-01', '2026-01-01', '{}')
      `;
        yield* registry.createTeam({ id: teamId, projectId, name: "Review" });
        yield* registry.createAgent(
          { id: agentId, teamId, name: "Lead", managerId: null, profile },
          "owner",
        );
        yield* registry.createAgent(
          { id: memberId, teamId, name: "Member", managerId: agentId, profile },
          "owner",
        );
        yield* registry.adoptThread(agentId, threadId);
        yield* registry.adoptThread(memberId, otherThreadId);

        assert.deepEqual(
          yield* Effect.flip(assignments.createTask(successor)),
          reject("invalid_predecessor"),
        );
        assert.isTrue(Option.isNone(yield* assignments.getTask(successor.id)));
        const task = yield* assignments.createTask(predecessor);
        assert.deepEqual(yield* assignments.createTask(predecessor), task);
        assert.deepEqual(
          yield* Effect.flip(assignments.createTask({ ...predecessor, title: "Different" })),
          reject("identity_conflict"),
        );
        assert.isFalse(yield* assignments.unblocksTask(predecessor.id));
        yield* assignments.createTask(successor);
        assert.isTrue(yield* assignments.unblocksTask(predecessor.id));
        yield* assignments.createTask(competing);
        const pending = yield* assignments.recordAdmission(pendingRequest, waitCapacity);
        yield* assignments.recordAdmission(cancelledRequest, null, "queued");
        const cancelled = yield* assignments.cancelAdmission(cancelledRequest.id);
        assert.deepEqual(
          yield* Effect.flip(
            assignments.recordAdmission({ ...pendingRequest, priority: "qa" }, null),
          ),
          reject("identity_conflict"),
        );
        const privateUseId = AgentTaskId.make("\uE000");
        const emojiId = AgentTaskId.make("😀");
        yield* assignments.createTask({ ...competing, id: privateUseId });
        yield* assignments.createTask({ ...competing, id: emojiId });
        const unicode = {
          ...competing,
          id: AgentTaskId.make("unicode"),
          predecessors: [privateUseId, emojiId],
        };
        const created = yield* assignments.createTask(unicode);
        assert.deepEqual(
          yield* assignments.createTask({ ...unicode, predecessors: [emojiId, privateUseId] }),
          created,
        );
        yield* sql`UPDATE projection_projects SET archived_at = '2026-01-02' WHERE project_id = ${projectId}`;
        assert.deepEqual(
          yield* Effect.flip(
            assignments.createTask({ ...competing, id: AgentTaskId.make("archived") }),
          ),
          reject("project_unavailable"),
        );
        assert.deepEqual(
          yield* Effect.flip(assignments.claim(initialClaims[0]!)),
          reject("agent_unavailable"),
        );
        yield* sql`UPDATE projection_projects SET archived_at = NULL WHERE project_id = ${projectId}`;
        assert.deepEqual(
          yield* Effect.flip(assignments.claim({ ...initialClaims[0]!, taskId: successor.id })),
          reject("task_waiting"),
        );
        const results = yield* Effect.forEach(
          initialClaims,
          (claim) => Effect.result(assignments.claim(claim, selectedModel)),
          {
            concurrency: 2,
          },
        );
        const accepted = results.filter(Result.isSuccess);
        assert.lengthOf(accepted, 1);
        assert.deepEqual(
          results.filter(Result.isFailure).map((result) => result.failure),
          [reject("assignment_conflict")],
        );
        const claim = accepted[0]!.success;
        const otherAgent = claim.agentId === agentId ? memberId : agentId;
        const competingClaim = {
          ...claim,
          id: AgentAssignmentId.make("competing-claim"),
          taskId: competing.id,
        };
        assert.deepEqual(
          yield* Effect.flip(assignments.claim({ ...competingClaim, agentId: otherAgent })),
          reject("assignment_conflict"),
        );
        const readOnly = yield* assignments.createTask({
          ...competing,
          id: AgentTaskId.make("read-only"),
          writeRepository: null,
        });
        assert.deepEqual(
          yield* Effect.flip(assignments.claim({ ...competingClaim, taskId: readOnly.id })),
          reject("assignment_conflict"),
        );
        assert.deepEqual(
          yield* Effect.flip(registry.releaseThread(claim.agentId, claim.threadId)),
          new AgentRegistry.AgentRegistryRejected({ reason: "thread_busy" }),
        );
        return { winner: claim, pending, cancelled };
      }).pipe(Effect.provide(agentLayer));

      const { retry, runId, suspensionRequest, suspension } = yield* Effect.gen(function* () {
        const assignments = yield* AgentAssignments.AgentAssignments;
        const sql = yield* SqlClient.SqlClient;
        assert.deepEqual(Option.getOrThrow(yield* assignments.getAdmission(pending.id)), pending);
        assert.deepEqual(yield* assignments.listPendingAdmissions, [
          { id: pending.id, managerThreadId: null },
        ]);
        assert.deepEqual(
          yield* Effect.flip(assignments.claim(pendingRequest)),
          reject("admission_pending"),
        );
        assert.deepEqual(yield* assignments.cancelAdmission(cancelled.id), cancelled);
        assert.deepEqual(yield* assignments.recordAdmission(cancelledRequest, null), cancelled);
        assert.deepEqual(
          yield* Effect.flip(assignments.claim(cancelledRequest)),
          reject("admission_pending"),
        );
        assert.deepEqual(yield* assignments.recordAdmission(pendingRequest, null), {
          ...pending,
          waitCapacity: null,
        });
        assert.deepEqual(Option.getOrThrow(yield* assignments.getAssignment(winner.id)), winner);
        assert.deepEqual(winner.modelSelection, selectedModel);
        assert.deepEqual(yield* assignments.claim(winner, profile.modelSelection), winner);
        assert.deepEqual(
          yield* Effect.flip(assignments.claim({ ...winner, assignedBy: "another manager" })),
          reject("identity_conflict"),
        );
        const worktreePath = "/assigned/implementation";
        const workspace = {
          worktreePath,
          previousPath: null,
          gitDirectory: "/project/.git",
          branch: "agent-implementation",
          baseCommit: "base",
          lockReason: "workspace-owner",
        };
        assert.deepEqual(yield* assignments.reserveWorkspace(winner.id, workspace), workspace);
        assert.deepEqual(yield* assignments.reserveWorkspace(winner.id, workspace), workspace);
        assert.deepEqual(
          yield* Effect.flip(assignments.getLaunch(winner.id)),
          reject("workspace_changed"),
        );
        assert.deepEqual(
          yield* Effect.flip(
            assignments.reserveWorkspace(winner.id, {
              ...workspace,
              worktreePath: "/assigned/another",
            }),
          ),
          reject("resource_conflict"),
        );
        yield* assignments.settle(winner.id, "failed");
        assert.deepEqual(
          yield* Effect.flip(assignments.reserveWorkspace(winner.id, workspace)),
          reject("assignment_unavailable"),
        );

        const retry = yield* assignments.claim({ ...winner, id: AgentAssignmentId.make("retry") });
        assert.equal(retry.attempt, 2);
        const runId = RunId.make("assignment-run");
        const historicalRun = RunId.make("historical-run");
        yield* assignments.reserveWorkspace(retry.id, workspace);
        yield* sql`
          INSERT INTO orchestration_v2_projection_runs
            (run_id, thread_id, ordinal, provider, status, requested_at, payload_json)
          VALUES (${historicalRun}, ${retry.threadId}, 1, 'codex', 'completed', '2026-01-01', '{}')
        `;
        assert.deepEqual(
          yield* Effect.flip(assignments.linkRun(retry.id, historicalRun)),
          reject("resource_conflict"),
        );
        assert.deepEqual(
          yield* Effect.flip(assignments.linkRun(retry.id, runId)),
          reject("resource_conflict"),
        );
        yield* sql`
        INSERT INTO orchestration_v2_projection_runs
          (run_id, thread_id, ordinal, provider, status, requested_at, payload_json)
        VALUES (${runId}, ${retry.threadId}, 2, 'codex', 'running', '2026-01-01',
          json_object('userMessageId', ${retry.messageId}))
      `;
        yield* assignments.linkRun(retry.id, runId);
        assert.deepEqual(
          yield* Effect.flip(assignments.settle(retry.id, "failed")),
          reject("thread_busy"),
        );
        const suspensionRequest = {
          id: AgentAssignmentSuspensionId.make("quota-pause"),
          assignmentId: retry.id,
          runId,
          requestedBy: "quota-policy",
          reason: "quota",
        } as const;
        const suspension = yield* assignments.requestSuspension(suspensionRequest);
        return { retry, runId, suspensionRequest, suspension };
      }).pipe(Effect.provide(agentLayer));

      const { candidate, proofs, next } = yield* Effect.gen(function* () {
        const assignments = yield* AgentAssignments.AgentAssignments;
        const sql = yield* SqlClient.SqlClient;
        assert.deepEqual(
          Option.getOrThrow(yield* assignments.getPendingSuspension(retry.id)),
          suspension,
        );
        assert.deepEqual(yield* assignments.requestSuspension(suspensionRequest), suspension);
        assert.deepEqual(
          yield* Effect.flip(
            assignments.withdrawManualSuspension({
              assignmentId: retry.id,
              id: suspension.id,
              actor: "manager",
            }),
          ),
          reject("suspension_unavailable"),
        );
        yield* sql`UPDATE orchestration_v2_projection_runs SET status = 'completed' WHERE run_id = ${runId}`;
        const settled = yield* assignments.settle(retry.id, "completed");
        assert.deepEqual(yield* assignments.settle(retry.id, "completed"), settled);
        assert.isTrue(Option.isNone(yield* assignments.getPendingSuspension(retry.id)));
        const publish = {
          assignmentId: retry.id,
          commitSha: "a".repeat(40),
          expectedRevision: null,
        };
        const candidate = yield* assignments.publishCandidate(publish, "manager");
        const requireApproval = assignments.requireApprovedCandidate(candidate);
        assert.deepEqual(yield* Effect.flip(requireApproval), reject("candidate_not_approved"));
        const reviewer = retry.agentId === memberId ? agentId : memberId;
        const qaAgent = TeamAgentId.make("qa");
        const qaThread = ThreadId.make("qa-thread");
        const registry = yield* AgentRegistry.AgentRegistry;
        yield* sql`
          INSERT INTO orchestration_v2_projection_threads
            (thread_id, project_id, title, default_provider, provider_instance_id, runtime_mode,
             interaction_mode, created_at, updated_at, payload_json)
          VALUES (${qaThread}, ${projectId}, 'QA', 'codex', 'codex', 'auto', 'default', '2026-01-01', '2026-01-01', '{}')
        `;
        yield* registry.createAgent(
          { id: qaAgent, teamId, name: "QA", managerId: agentId, profile },
          "owner",
        );
        yield* registry.adoptThread(qaAgent, qaThread);
        const finishEvidence = (
          name: string,
          agentId: typeof reviewer,
          kind: AgentCandidateAttestation["kind"],
          changes?: Partial<Pick<AgentCandidateAttestation, "revision" | "commitSha" | "verdict">>,
        ) =>
          Effect.gen(function* () {
            const taskId = AgentTaskId.make(name);
            const claim = {
              id: AgentAssignmentId.make(name),
              taskId,
              agentId,
              assignedBy: "manager",
            };
            yield* assignments.createTask({
              ...successor,
              id: taskId,
            });
            const evidence = yield* assignments.claim(claim);
            const runId = RunId.make(name);
            const output = JSON.stringify({
              value: {
                taskId: candidate.taskId,
                revision: candidate.revision,
                commitSha: candidate.commitSha,
                kind,
                verdict: "passed",
                ...changes,
              },
              submittedAt: "2026-01-01T00:00:00.000Z",
            });
            yield* sql`
            INSERT INTO orchestration_v2_projection_runs
              (run_id, thread_id, ordinal, provider, status, requested_at, payload_json)
            SELECT ${runId}, ${evidence.threadId}, coalesce(max(ordinal), 0) + 1, 'codex', 'completed',
              '2026-01-01', json_object('userMessageId', ${evidence.messageId}, 'output', json(${output}))
            FROM orchestration_v2_projection_runs WHERE thread_id = ${evidence.threadId}
          `;
            yield* assignments.linkRun(evidence.id, runId);
            return yield* assignments.settle(evidence.id, "completed");
          });
        const ready = yield* finishEvidence(successor.id, reviewer, "review");
        assert.equal(ready.attempt, 1);
        assert.equal(ready.taskId, successor.id);
        const record = (evidenceAssignmentId: AgentAssignmentId) =>
          assignments.recordCandidateAttestation({
            assignmentId: retry.id,
            candidateRevision: candidate.revision,
            evidenceAssignmentId,
          });
        const proof = yield* record(ready.id);
        assert.deepEqual(yield* Effect.flip(requireApproval), reject("candidate_not_approved"));
        assert.deepEqual(yield* record(ready.id), proof);
        const invalid = reject("candidate_evidence_invalid");
        const selfReview = yield* finishEvidence("self-review", retry.agentId, "qa");
        assert.deepEqual(yield* Effect.flip(record(selfReview.id)), invalid);
        const sameReviewer = yield* finishEvidence("same-reviewer", reviewer, "qa");
        assert.deepEqual(yield* Effect.flip(record(sameReviewer.id)), invalid);
        const wrongSha = yield* finishEvidence("wrong-sha", qaAgent, "qa", {
          commitSha: "b".repeat(40),
        });
        assert.deepEqual(yield* Effect.flip(record(wrongSha.id)), invalid);
        const qa = yield* finishEvidence("qa", qaAgent, "qa");
        const proofs = [yield* record(qa.id), proof];
        yield* requireApproval;
        assert.deepEqual(
          yield* Effect.flip(
            assignments.requireApprovedCandidate({ ...candidate, commitSha: "b".repeat(40) }),
          ),
          reject("candidate_changed"),
        );
        const updates = yield* Effect.forEach(
          ["c".repeat(40), "d".repeat(40)],
          (commitSha) =>
            Effect.result(
              assignments.publishCandidate(
                { ...publish, expectedRevision: candidate.revision, commitSha },
                "manager",
              ),
            ),
          { concurrency: 2 },
        );
        const accepted = updates.filter(Result.isSuccess);
        assert.lengthOf(accepted, 1);
        assert.deepEqual(
          updates.filter(Result.isFailure).map((result) => result.failure),
          [reject("candidate_changed")],
        );
        const next = accepted[0]!.success;
        assert.deepEqual(yield* Effect.flip(requireApproval), reject("candidate_changed"));
        assert.deepEqual(next.attestations, []);
        assert.deepEqual(yield* Effect.flip(record(ready.id)), reject("candidate_changed"));
        assert.deepEqual(yield* assignments.publishCandidate(publish, "manager"), {
          ...candidate,
          attestations: proofs,
        });
        const nextRevision = { revision: next.revision, commitSha: next.commitSha };
        const nextReview = yield* finishEvidence("review-next", reviewer, "review", nextRevision);
        const failedQa = yield* finishEvidence("qa-next", qaAgent, "qa", {
          ...nextRevision,
          verdict: "failed",
        });
        const nextProofs = yield* Effect.forEach(
          [failedQa.id, nextReview.id],
          (evidenceAssignmentId) =>
            assignments.recordCandidateAttestation({
              assignmentId: retry.id,
              candidateRevision: next.revision,
              evidenceAssignmentId,
            }),
        );
        assert.deepEqual(
          yield* Effect.flip(assignments.requireApprovedCandidate(next)),
          reject("candidate_not_approved"),
        );
        return { candidate, proofs, next: { ...next, attestations: nextProofs } };
      }).pipe(Effect.provide(agentLayer));

      yield* Effect.gen(function* () {
        const assignments = yield* AgentAssignments.AgentAssignments;
        assert.deepEqual(
          Option.getOrThrow(yield* assignments.getCandidate(candidate.taskId, null)),
          next,
        );
        assert.deepEqual(
          Option.getOrThrow(yield* assignments.getCandidate(candidate.taskId, candidate.revision)),
          { ...candidate, attestations: proofs },
        );
      }).pipe(Effect.provide(agentLayer));
    }).pipe(Effect.provide(NodeServices.layer)),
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
