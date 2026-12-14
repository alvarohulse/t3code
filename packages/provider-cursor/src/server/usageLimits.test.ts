import { describe, expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import * as HttpClient from "effect/http/HttpClient";
import * as TestClock from "effect/testing/TestClock";
import { cursorUsageResponseToLimits, readCursorUsageLimits } from "./usageLimits.ts";

describe("Cursor usage limits", () => {
  const checkedAt = "2026-09-16T00:00:00.000Z";
  const team = {
    id: 42,
    hasBilling: true,
    billingCycleStart: "1788220800000",
    billingCycleEnd: "1790812800000",
  };
  const responses = {
    exchange_user_api_key: { accessToken: "api-key-access-token" },
    GetCurrentPeriodUsage: { planUsage: {} },
    GetTeams: { teams: [{ id: 1, hasBilling: false }, team] },
    GetMe: { userId: 7 },
    GetDailySpendByCategory: {
      dailySpend: [
        { day: "2026-09-01", category: "example", spendCents: 200 },
        { day: "2026-09-02", category: "Other", spendCents: 50 },
      ],
      effectiveLimitCents: 1000,
    },
  };

  const probe = Effect.fn("test.probeCursorLimits")(function* (
    overrides: Partial<Record<keyof typeof responses, unknown>> = {},
    apiEndpoint = "",
    environment: NodeJS.ProcessEnv = { CURSOR_AUTH_TOKEN: "fixture" },
  ) {
    yield* TestClock.setTime(Date.parse(checkedAt));
    const requests: Request[] = [];
    const replies: Record<string, unknown> = { ...responses, ...overrides };
    const limits = yield* readCursorUsageLimits({ apiEndpoint }, environment).pipe(
      Effect.provide(FetchHttpClient.layer),
      Effect.provideService(FetchHttpClient.Fetch, async (input, init) => {
        const request = new Request(input, init);
        requests.push(request);
        const reply = replies[request.url.split("/").at(-1)!];
        return reply instanceof Response ? reply : Response.json(reply);
      }),
    );
    return { limits, requests };
  });

  it.effect("falls back to all categories for the signed-in member's billing cycle", () =>
    Effect.gen(function* () {
      const { limits, requests } = yield* probe();
      expect(limits).toEqual({
        checkedAt,
        windows: [
          {
            id: "monthlySpend",
            kind: "monthly",
            label: "Monthly spend",
            usedPercent: 25,
            resetsAt: "2026-10-01T00:00:00.000Z",
            windowDurationMins: 43200,
          },
        ],
      });
      for (const request of requests) {
        expect(request.method).toBe("POST");
        expect(request.redirect).toBe("error");
        expect(request.headers.get("authorization")).toBe("Bearer fixture");
        expect(request.url).toMatch(
          /^https:\/\/api2\.cursor\.sh\/aiserver\.v1\.DashboardService\//,
        );
      }
      const spend = requests.at(-1)!;
      expect(spend.url).toMatch(/\/GetDailySpendByCategory$/);
      expect(yield* Effect.promise(() => spend.json())).toEqual({
        teamId: 42,
        userId: 7,
        periodStartMs: team.billingCycleStart,
        periodEndMs: team.billingCycleEnd,
        groupBy: "SPEND_GROUP_BY_CATEGORY_MODEL",
      });
    }),
  );

  it.effect("never guesses a billing team, cycle, or user or probes a proxy for membership", () =>
    Effect.gen(function* () {
      for (const overrides of [
        { GetTeams: { teams: [team, { ...team, id: 2 }] } },
        { GetTeams: { teams: [{ ...team, billingCycleEnd: "1789000000000" }] } },
        { GetTeams: {} },
        { GetMe: { userId: 0 } },
      ]) {
        const { limits, requests } = yield* probe(overrides);
        expect(limits.windows).toEqual([]);
        expect(requests.some((request) => request.url.endsWith("/GetDailySpendByCategory"))).toBe(
          false,
        );
      }
      const proxy = yield* probe({}, "https://proxy.example");
      expect(proxy.requests.map((request) => request.url)).toEqual([
        "https://proxy.example/aiserver.v1.DashboardService/GetCurrentPeriodUsage",
      ]);
      expect(proxy.limits.unavailable?.reason).toBe("unsupported");
    }),
  );

  it.effect("does not report a balance from partial spend, missing caps, or failed reads", () =>
    Effect.gen(function* () {
      for (const reply of [
        { effectiveLimitCents: 1000, dailySpend: [] },
        { dailySpend: [{ spendCents: 5 }] },
        { effectiveLimitCents: 1000, dailySpend: [{ spendCents: 5 }, {}] },
        { ...responses.GetDailySpendByCategory, effectiveLimitCents: 0 },
        { ...responses.GetDailySpendByCategory, error: "unavailable" },
        new Response(null, { status: 403 }),
      ]) {
        const { limits } = yield* probe({ GetDailySpendByCategory: reply });
        expect(limits.windows).toEqual([]);
        expect(limits.unavailable?.reason).toBe("probeFailed");
      }
    }),
  );

  it("uses the advertised percentages and billing-cycle reset", () => {
    const limits = cursorUsageResponseToLimits(
      {
        billingCycleEnd: "1789876386000",
        planUsage: { totalPercentUsed: 72.4, autoPercentUsed: 69.5, apiPercentUsed: 100 },
      },
      checkedAt,
    );
    expect(limits.windows).toEqual(
      expect.arrayContaining([
        {
          id: "totalPercentUsed",
          kind: "monthly",
          label: "Overall",
          usedPercent: 72.4,
          resetsAt: "2026-09-20T03:53:06.000Z",
        },
        {
          id: "autoPercentUsed",
          kind: "monthly",
          label: "Cursor Models",
          usedPercent: 69.5,
          resetsAt: "2026-09-20T03:53:06.000Z",
        },
        {
          id: "apiPercentUsed",
          kind: "monthly",
          label: "Other Models",
          usedPercent: 100,
          resetsAt: "2026-09-20T03:53:06.000Z",
        },
      ]),
    );
  });

  it.effect("exchanges an API key to read its account limits", () =>
    Effect.gen(function* () {
      const { limits, requests } = yield* probe(
        { GetCurrentPeriodUsage: { planUsage: { totalPercentUsed: 37 } } },
        "",
        { CURSOR_API_KEY: "api-key" },
      );
      expect(
        requests.map(({ url, headers, redirect }) => [url, headers.get("authorization"), redirect]),
      ).toEqual([
        ["https://api2.cursor.sh/auth/exchange_user_api_key", "Bearer api-key", "error"],
        [
          "https://api2.cursor.sh/aiserver.v1.DashboardService/GetCurrentPeriodUsage",
          "Bearer api-key-access-token",
          "error",
        ],
      ]);
      expect(limits.windows[0]?.usedPercent).toBe(37);
    }),
  );

  it.effect("does not send an API key to a custom endpoint", () =>
    Effect.gen(function* () {
      for (const [apiEndpoint, environment] of [
        ["http://localhost:3000", { CURSOR_API_KEY: "api-key" }],
        ["", { CURSOR_API_ENDPOINT: "http://localhost:3000", CURSOR_API_KEY: "api-key" }],
        ["", { CURSOR_API_ENDPOINT: "https://cursor-proxy.example", CURSOR_API_KEY: "api-key" }],
        ["https://cursor-proxy.example", { CURSOR_API_KEY: "api-key" }],
      ] as const) {
        const limits = yield* readCursorUsageLimits({ apiEndpoint }, environment).pipe(
          Effect.provideService(
            HttpClient.HttpClient,
            HttpClient.make(() => Effect.die("must not send an API key to a proxy")),
          ),
        );
        expect(limits.unavailable?.reason).toBe("unsupported");
        expect(limits.unavailable?.message).toContain("default Cursor endpoint");
      }
    }),
  );
});
