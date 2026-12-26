import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { ServerProviderUsageWindow } from "@t3tools/contracts/providerUsageLimits";
import type { ServerProvider } from "@t3tools/contracts/server";
import { applyUsageLimitsUpdate } from "@t3tools/provider-core/server/usageLimits";
import { describe, expect, it } from "vite-plus/test";

import { evaluateProviderCapacity } from "./AgentProviderCapacity.ts";

const instanceId = ProviderInstanceId.make("team-provider");
const aliasId = ProviderInstanceId.make("team-alias");
const checkedAt = "2026-12-26T14:00:00.000Z";
const resetsAt = "2026-12-26T16:00:00.000Z";
const now = Date.parse("2026-12-26T14:02:00.000Z");
const baseWindow = {
  id: "primary",
  kind: "session",
  label: "Session",
  resetsAt,
} as const;

const quotaWindow = (
  usedPercent: number,
  overrides: Partial<ServerProviderUsageWindow> = {},
): ServerProviderUsageWindow => ({ ...baseWindow, usedPercent, ...overrides });

const snapshot = (
  windows: readonly ServerProviderUsageWindow[],
  overrides: Partial<ServerProvider> = {},
): ServerProvider => ({
  instanceId,
  driver: ProviderDriverKind.make("codex"),
  enabled: true,
  installed: true,
  version: null,
  status: "ready",
  auth: { status: "authenticated", type: "oauth" },
  checkedAt,
  models: [],
  slashCommands: [],
  skills: [],
  usageLimits: { checkedAt, windows },
  ...overrides,
});

const evaluate = (
  providers: readonly ServerProvider[],
  overrides: Partial<Parameters<typeof evaluateProviderCapacity>[0]> = {},
) =>
  evaluateProviderCapacity({
    selection: { instanceId, model: "test-model" },
    providers,
    instances: [],
    enabledForProject: true,
    now,
    ...overrides,
  });

describe("agent provider capacity", () => {
  it.each([
    [84, "ordinary"],
    [85, "reserved"],
    [89, "reserved"],
    [90, "paused"],
  ])("uses the most consumed applicable window at %s percent", (usedPercent, band) => {
    const weekly = quotaWindow(usedPercent, { id: "secondary", kind: "weekly" });
    expect(evaluate([snapshot([quotaWindow(40), weekly])])).toMatchObject({
      band,
      window: { id: "secondary", usedPercent, observedAt: checkedAt },
      nextCheckAt: resetsAt,
    });
  });

  it("uses family and explicit model scope for Claude, Codex and Antigravity", () => {
    const unrelated = quotaWindow(95, { id: "other", modelIds: ["other-model"] });
    expect(evaluate([snapshot([quotaWindow(50), unrelated])]).band).toBe("ordinary");

    const claude = snapshot(
      [quotaWindow(50, { id: "five_hour" }), quotaWindow(98, { id: "seven_day_opus" })],
      { driver: ProviderDriverKind.make("claudeAgent") },
    );
    expect(evaluate([claude], { selection: { instanceId, model: "claude-sonnet-5" } }).band).toBe(
      "ordinary",
    );
    expect(evaluate([claude], { selection: { instanceId, model: "claude-opus-5" } }).band).toBe(
      "paused",
    );

    const antigravity = snapshot(
      [quotaWindow(20, { id: "gemini-pro" }), quotaWindow(98, { id: "3p-pro" })],
      {
        driver: ProviderDriverKind.make("antigravity"),
        models: [
          {
            slug: "gemini-pro",
            name: "Gemini",
            aliases: ["default"],
            isCustom: false,
            capabilities: null,
          },
        ],
      },
    );
    expect(evaluate([antigravity], { selection: { instanceId, model: "default" } }).band).toBe(
      "ordinary",
    );
  });

  it("keeps an untouched window stale after a newer partial report", () => {
    const original = snapshot([
      quotaWindow(8),
      quotaWindow(87, { id: "secondary", kind: "weekly" }),
    ]);
    const updateTime = "2026-12-26T14:11:00.000Z";
    const usageLimits = applyUsageLimitsUpdate({
      previous: original.usageLimits,
      update: { windows: [quotaWindow(9)] },
      checkedAt: updateTime,
    });
    expect(evaluate([{ ...original, usageLimits }], { now: Date.parse(updateTime) })).toMatchObject(
      {
        band: "unknown",
        reason: "stale_above_threshold",
        window: { id: "secondary", usedPercent: 87, observedAt: checkedAt },
      },
    );
  });

  it("accepts a fresher report from a verified alias without using unrelated credentials", () => {
    const primary = snapshot([], {
      usageLimits: { checkedAt, windows: [quotaWindow(92)], credentialFingerprint: "same" },
    });
    const refill = "2026-12-26T14:01:00.000Z";
    const alias = snapshot([], {
      instanceId: aliasId,
      usageLimits: { checkedAt: refill, windows: [quotaWindow(29)], credentialFingerprint: "same" },
    });
    expect(evaluate([primary, alias])).toMatchObject({
      band: "ordinary",
      window: { usedPercent: 29, observedAt: refill },
    });
    const otherAccount = {
      ...alias,
      usageLimits: { ...alias.usageLimits!, credentialFingerprint: "different" },
    };
    expect(evaluate([primary, otherAccount]).band).toBe("paused");
  });

  it("does not grant capacity for a missing reading, failed access, or elapsed reset", () => {
    expect(evaluate([snapshot([])])).toMatchObject({ band: "unknown", reason: "quota_missing" });
    expect(
      evaluate([snapshot([], { usageLimits: { checkedAt, windows: [], needsUsageAccess: true } })]),
    ).toMatchObject({ band: "unknown", reason: "usage_access_required" });
    expect(evaluate([snapshot([quotaWindow(20, { resetsAt: checkedAt })])])).toMatchObject({
      band: "unknown",
      reason: "quota_stale",
    });
    expect(
      evaluate([snapshot([], { usageLimits: { checkedAt, windows: [], zeroSpendCap: true } })]),
    ).toMatchObject({ band: "paused", reason: "spend_cap" });
  });
});
