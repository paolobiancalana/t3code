import type { AgentProviderCapacity } from "@t3tools/contracts/agentTeamManager";
import type { ModelSelection } from "@t3tools/contracts/modelSelection";
import type { ServerProviderUsageWindow } from "@t3tools/contracts/providerUsageLimits";
import { isProviderAvailable, type ServerProvider } from "@t3tools/contracts/server";
import type { ProviderInstance } from "@t3tools/provider-core/server/driver";
import { usageReports } from "@t3tools/provider-core/server/usageLimits";
import { resolveSelectableModel } from "@t3tools/shared/model";
import { planUsageWindows, usageWindowAppliesToModel } from "@t3tools/shared/usageLimits";

const defaultPolicy = { reserveAt: 85, pauseAt: 90, maxAgeMs: 10 * 60_000 };

type ObservedWindow = {
  readonly window: ServerProviderUsageWindow;
  readonly checkedAt: string;
};

export function resolveAgentAlternative(
  selection: ModelSelection,
  provider: ServerProvider,
): ModelSelection | undefined {
  const slug = resolveSelectableModel(provider.driver, selection.model, provider.models);
  const model = provider.models.find((entry) => entry.slug === slug);
  if (model === undefined || slug === null) return;
  const descriptors = model.capabilities?.optionDescriptors ?? [];
  for (const { id, value } of selection.options ?? []) {
    const descriptor = descriptors.find((entry) => entry.id === id);
    if (descriptor === undefined) return;
    if (
      descriptor.type === "boolean"
        ? typeof value !== "boolean"
        : !descriptor.options.some((option) => option.id === value)
    )
      return;
  }
  return { ...selection, model: slug };
}

function sharesQuota(
  left: ServerProvider,
  right: ServerProvider,
  instances: readonly ProviderInstance[],
) {
  if (
    left.driver !== right.driver ||
    left.auth.status !== "authenticated" ||
    right.auth.status !== "authenticated" ||
    left.auth.type !== right.auth.type ||
    left.auth.workspaceId !== right.auth.workspaceId ||
    left.auth.endpoint !== right.auth.endpoint ||
    left.auth.endpointUnknown ||
    right.auth.endpointUnknown
  ) {
    return false;
  }
  const fingerprint = left.usageLimits?.credentialFingerprint;
  if (fingerprint !== undefined || right.usageLimits?.credentialFingerprint !== undefined) {
    return fingerprint !== undefined && fingerprint === right.usageLimits?.credentialFingerprint;
  }

  const leftInstance = instances.find((instance) => instance.instanceId === left.instanceId);
  const rightInstance = instances.find((instance) => instance.instanceId === right.instanceId);
  const leftBinding = leftInstance?.auth?.credentialBinding;
  const rightBinding = rightInstance?.auth?.credentialBinding;
  return (
    leftBinding !== undefined &&
    leftBinding.owner === rightBinding?.owner &&
    leftBinding.key === rightBinding.key &&
    (leftBinding.owner === "t3" ||
      (leftInstance?.usageLimitKey !== undefined &&
        leftInstance.usageLimitKey === rightInstance?.usageLimitKey))
  );
}

export function evaluateProviderCapacity(input: {
  readonly selection: ModelSelection;
  readonly providers: readonly ServerProvider[];
  readonly instances: readonly ProviderInstance[];
  readonly enabledForProject: boolean;
  readonly now: number;
  readonly policy?: typeof defaultPolicy;
}): AgentProviderCapacity {
  const { selection, providers, instances, enabledForProject, now, policy = defaultPolicy } = input;
  const { instanceId, model } = selection;
  const provider = providers.find((candidate) => candidate.instanceId === instanceId);
  const target = { instanceId, model };
  if (
    !enabledForProject ||
    !provider?.enabled ||
    !provider.installed ||
    !isProviderAvailable(provider) ||
    provider.status === "error" ||
    provider.auth.status === "unauthenticated"
  ) {
    return { ...target, band: "unavailable", reason: "provider_unavailable" };
  }
  if (provider.usageLimits?.needsUsageAccess) {
    return { ...target, band: "unknown", reason: "usage_access_required" };
  }
  if (!["codex", "claudeAgent", "antigravity"].includes(provider.driver)) {
    return { ...target, band: "unknown", reason: "quota_missing" };
  }

  const reports = providers
    .filter((candidate) => candidate === provider || sharesQuota(provider, candidate, instances))
    .flatMap(usageReports);
  const windows = new Map<string, ObservedWindow>();
  let completeAt = -Infinity;
  let zeroSpendCap = false;
  let hasCompleteWindow = false;

  // A partial report supersedes only the windows it measured.
  for (const { usageLimits, partial } of reports) {
    if (!usageLimits || usageLimits.needsUsageAccess) continue;
    const { checkedAt } = usageLimits;
    const time = Date.parse(checkedAt);
    if (!Number.isFinite(time) || time > now) continue;
    if (!partial && !usageLimits.unavailable && time >= completeAt) {
      zeroSpendCap =
        time === completeAt
          ? zeroSpendCap || usageLimits.zeroSpendCap === true
          : usageLimits.zeroSpendCap === true;
      completeAt = time;
    }
    if (usageLimits.unavailable && !partial) continue;
    for (const window of planUsageWindows(provider.driver, usageLimits.windows)) {
      if (!usageWindowAppliesToModel(provider, window, model)) continue;
      if (!partial) hasCompleteWindow = true;
      const previous = windows.get(window.id);
      const previousTime = Date.parse(previous?.checkedAt ?? "");
      if (
        previous === undefined ||
        time > previousTime ||
        (time === previousTime && window.usedPercent > previous.window.usedPercent)
      ) {
        windows.set(window.id, { window, checkedAt });
      }
    }
  }

  // With a Claude subscription, the spend cap applies to extra usage only.
  const hasPlan =
    provider.driver === "claudeAgent" && (windows.has("five_hour") || windows.has("seven_day"));
  if (hasPlan) windows.delete("monthly_spend");
  else if (zeroSpendCap) return { ...target, band: "paused", reason: "spend_cap" };

  const observed = [...windows.values()].sort(
    (a, b) => b.window.usedPercent - a.window.usedPercent,
  );
  const limiting = observed[0];
  if (!limiting) return { ...target, band: "unknown", reason: "quota_missing" };

  const reset = observed
    .map(({ window }) => window.resetsAt)
    .filter((time): time is string => time !== undefined && Date.parse(time) > now)
    .sort((a, b) => Date.parse(a) - Date.parse(b))[0];
  const withWindow = ({ window, checkedAt }: ObservedWindow) => ({
    ...target,
    window: {
      id: window.id,
      usedPercent: window.usedPercent,
      observedAt: checkedAt,
    },
    ...(reset === undefined ? {} : { nextCheckAt: reset }),
  });
  const result = withWindow(limiting);
  if (limiting.window.usedPercent >= policy.pauseAt)
    return { ...result, band: "paused", reason: "quota_ceiling" };

  const stale = observed.filter(
    ({ window, checkedAt }) =>
      now - Date.parse(checkedAt) >= policy.maxAgeMs ||
      (window.resetsAt !== undefined && Date.parse(window.resetsAt) <= now),
  );
  const staleRestriction = stale[0];
  if (staleRestriction) {
    return {
      ...withWindow(staleRestriction),
      band: "unknown",
      reason:
        staleRestriction.window.usedPercent >= policy.reserveAt
          ? "stale_above_threshold"
          : "quota_stale",
    };
  }
  if (!hasCompleteWindow) return { ...result, band: "unknown", reason: "quota_missing" };
  return limiting.window.usedPercent >= policy.reserveAt
    ? { ...result, band: "reserved", reason: "reserved_budget" }
    : { ...result, band: "ordinary", reason: "within_budget" };
}
