import type { ServerProviderUsageWindow } from "@t3tools/contracts";
import type { CursorSettings } from "../settings.ts";
import { CURSOR_USAGE_WINDOWS } from "@t3tools/shared/usageLimits";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import {
  clampPercent,
  makeUnavailableUsageLimits,
  makeUsageLimits,
} from "@t3tools/provider-core/server/usageLimits";
import { DEFAULT_CURSOR_API_ENDPOINT, exchangeCursorApiKey } from "./apiKey.ts";
import { dashboardSuccess, readCursorDashboard, readCursorMembership } from "./dashboard.ts";

const CursorUsageResponse = Schema.Struct({
  ...dashboardSuccess,
  billingCycleStart: Schema.optional(Schema.Union([Schema.String, Schema.Number])),
  billingCycleEnd: Schema.optional(Schema.Union([Schema.String, Schema.Number])),
  planUsage: Schema.optional(
    Schema.NullOr(
      Schema.Struct({
        totalPercentUsed: Schema.optional(Schema.NullOr(Schema.Number)),
        autoPercentUsed: Schema.optional(Schema.NullOr(Schema.Number)),
        apiPercentUsed: Schema.optional(Schema.NullOr(Schema.Number)),
      }),
    ),
  ),
});

const decodeUsage = Schema.decodeUnknownEffect(CursorUsageResponse);
const isMillis = Schema.is(Schema.String.check(Schema.isPattern(/^[1-9]\d*$/)));
const decodeSpend = Schema.decodeUnknownEffect(
  Schema.Struct({
    ...dashboardSuccess,
    dailySpend: Schema.NonEmptyArray(
      Schema.Struct({ spendCents: Schema.Finite.check(Schema.isGreaterThanOrEqualTo(0)) }),
    ),
    effectiveLimitCents: Schema.Finite.check(Schema.isGreaterThan(0)),
  }),
);

/** Cursor's dashboard percentages include bonus usage; spend / limit does not. */
export function cursorUsageResponseToLimits(
  response: typeof CursorUsageResponse.Type,
  checkedAt: string,
) {
  const reset = DateTime.make(Number(response.billingCycleEnd));
  const resetsAt =
    Number(response.billingCycleEnd) > 0 && Option.isSome(reset)
      ? DateTime.formatIso(reset.value)
      : undefined;
  const cycleStart = Number(response.billingCycleStart);
  const windowDurationMins =
    resetsAt && cycleStart > 0
      ? Math.round((Number(response.billingCycleEnd) - cycleStart) / 60_000)
      : 0;
  const windows: ServerProviderUsageWindow[] = [];
  if (response.planUsage) {
    for (const { id, label } of CURSOR_USAGE_WINDOWS) {
      const usedPercent = response.planUsage[id];
      if (usedPercent == null || !Number.isFinite(usedPercent) || usedPercent < 0) continue;
      windows.push({
        id,
        kind: "monthly",
        label,
        usedPercent: clampPercent(usedPercent),
        ...(resetsAt ? { resetsAt } : {}),
        ...(windowDurationMins > 0 ? { windowDurationMins } : {}),
      });
    }
  }
  return windows.length > 0
    ? makeUsageLimits({ checkedAt, windows })
    : makeUnavailableUsageLimits({ checkedAt, reason: "unsupported" });
}

export const readCursorUsageLimits = Effect.fn("readCursorUsageLimits")(function* (
  settings: Pick<CursorSettings, "apiEndpoint">,
  environment: NodeJS.ProcessEnv = process.env,
) {
  const now = yield* DateTime.now;
  const checkedAt = DateTime.formatIso(now);
  return yield* Effect.gen(function* () {
    const endpoint = (
      settings.apiEndpoint?.trim() ||
      environment.CURSOR_API_ENDPOINT?.trim() ||
      DEFAULT_CURSOR_API_ENDPOINT
    ).replace(/\/$/, "");
    let token = environment.CURSOR_AUTH_TOKEN?.trim();
    const apiKey = environment.CURSOR_API_KEY?.trim();
    if (!token && apiKey) {
      if (endpoint !== DEFAULT_CURSOR_API_ENDPOINT) {
        return makeUnavailableUsageLimits({
          checkedAt,
          reason: "unsupported",
          message: "Grok Build usage for an API key requires the default Cursor endpoint.",
        });
      }
      token = yield* exchangeCursorApiKey(apiKey);
    }
    if (!token) return makeUnavailableUsageLimits({ checkedAt, reason: "unsupported" });
    const body = yield* readCursorDashboard(token, {
      method: "GetCurrentPeriodUsage",
      endpoint,
    }).pipe(Effect.flatMap(decodeUsage));
    const plan = cursorUsageResponseToLimits(body, checkedAt);
    if (plan.windows.length > 0 || endpoint !== DEFAULT_CURSOR_API_ENDPOINT) return plan;

    // Some team accounts expose a personal spend cap instead of plan percentages.
    const { teams, userId } = yield* readCursorMembership(token);
    const billed = teams.filter((team) => team.hasBilling === true);
    const team = billed[0];
    if (!team || billed.length !== 1) return plan;
    const { billingCycleStart: periodStartMs, billingCycleEnd: periodEndMs } = team;
    if (!isMillis(periodStartMs) || !isMillis(periodEndMs)) return plan;
    const start = Number(periodStartMs);
    const end = Number(periodEndMs);
    const reset = DateTime.make(end);
    const current = DateTime.toEpochMillis(now);
    const windowDurationMins = Math.round((end - start) / 60_000);
    if (start > current || end <= current || Option.isNone(reset) || windowDurationMins <= 0) {
      return plan;
    }
    const { dailySpend, effectiveLimitCents } = yield* readCursorDashboard(token, {
      method: "GetDailySpendByCategory",
      teamId: team.id,
      userId,
      periodStartMs,
      periodEndMs,
      groupBy: "SPEND_GROUP_BY_CATEGORY_MODEL",
    }).pipe(Effect.flatMap(decodeSpend));
    const spent = dailySpend.reduce((sum, row) => sum + row.spendCents, 0);
    const usedPercent = (spent / effectiveLimitCents) * 100;
    if (!Number.isFinite(usedPercent)) return plan;
    return makeUsageLimits({
      checkedAt,
      windows: [
        {
          id: "monthlySpend",
          kind: "monthly",
          label: "Monthly spend",
          usedPercent: clampPercent(usedPercent),
          resetsAt: DateTime.formatIso(reset.value),
          windowDurationMins,
        },
      ],
    });
  }).pipe(
    Effect.timeout("10 seconds"),
    Effect.orElseSucceed(() =>
      makeUnavailableUsageLimits({
        checkedAt,
        reason: "probeFailed",
        message: "Grok Build could not read usage limits.",
      }),
    ),
  );
});
