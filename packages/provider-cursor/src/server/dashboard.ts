import * as Effect from "effect/Effect";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpClientRequest from "effect/http/HttpClientRequest";
import * as HttpClientResponse from "effect/http/HttpClientResponse";
import * as Schema from "effect/Schema";
import { DEFAULT_CURSOR_API_ENDPOINT } from "./apiKey.ts";

type DashboardRequest =
  | { method: "GetCurrentPeriodUsage"; endpoint: string }
  | { method: "GetMe" | "GetTeams" }
  | {
      method: "GetDailySpendByCategory";
      teamId: number;
      userId: number;
      periodStartMs: string;
      periodEndMs: string;
      groupBy: "SPEND_GROUP_BY_CATEGORY_MODEL";
    };

// The dashboard can return an error envelope with a successful HTTP status.
export const dashboardSuccess = {
  error: Schema.optionalKey(Schema.Never),
  message: Schema.optionalKey(Schema.Never),
  code: Schema.optionalKey(Schema.Never),
};

export const readCursorDashboard = Effect.fn("readCursorDashboard")(function* (
  token: string,
  request: DashboardRequest,
) {
  const client = yield* HttpClient.HttpClient;
  const { method, ...fields } = request;
  const endpoint =
    request.method === "GetCurrentPeriodUsage" ? request.endpoint : DEFAULT_CURSOR_API_ENDPOINT;
  const response = yield* client
    .execute(
      HttpClientRequest.post(`${endpoint}/aiserver.v1.DashboardService/${method}`).pipe(
        HttpClientRequest.bearerToken(token),
        HttpClientRequest.setHeaders({
          "connect-protocol-version": "1",
          "x-cursor-client-type": "cli",
        }),
        HttpClientRequest.bodyJsonUnsafe(method === "GetDailySpendByCategory" ? fields : {}),
      ),
    )
    .pipe(Effect.provideService(FetchHttpClient.RequestInit, { redirect: "error" }));
  return yield* (yield* HttpClientResponse.filterStatusOk(response)).json;
}, Effect.timeout("10 seconds"));

const Id = Schema.Int.check(Schema.isBetween({ minimum: 1, maximum: Number.MAX_SAFE_INTEGER }));
const decodeUser = Schema.decodeUnknownEffect(Schema.Struct({ ...dashboardSuccess, userId: Id }));
const decodeTeams = Schema.decodeUnknownEffect(
  Schema.Struct({
    ...dashboardSuccess,
    teams: Schema.optionalKey(
      Schema.Array(
        Schema.Struct({
          id: Id,
          // History needs only the IDs. Validate billing details only when reading limits.
          hasBilling: Schema.optionalKey(Schema.Unknown),
          billingCycleStart: Schema.optionalKey(Schema.Unknown),
          billingCycleEnd: Schema.optionalKey(Schema.Unknown),
        }),
      ),
    ),
  }),
);

export const readCursorMembership = Effect.fn("readCursorMembership")(function* (token: string) {
  const [{ teams }, { userId }] = yield* Effect.all(
    [
      readCursorDashboard(token, { method: "GetTeams" }).pipe(Effect.flatMap(decodeTeams)),
      readCursorDashboard(token, { method: "GetMe" }).pipe(Effect.flatMap(decodeUser)),
    ],
    { concurrency: 2 },
  );
  return { teams: teams ?? [], userId };
});
