# Usage and limits

Track token usage, cache hit rates, estimated API-equivalent costs, and pooled subscription quotas across all connected environments.

- **Open Usage**: Click **Usage** in the sidebar, press `mod+u` (web/desktop outside terminals), or pick **Usage** on mobile.
- **Quick shortcuts** (web/desktop on Usage): `C` (Cost), `T` (Tokens), `L` (Limits), `mod+Shift+1/2/3/4` (24h / 7d / 30d / 90d), `Esc` (back).

## Understand your usage

Usage aggregates history across Codex, Claude Code, Grok Build, OpenCode, Antigravity, Pi, and Muse Code from your selected environments. Estimates reflect API-equivalent rates (not your subscription bill); **Premium** shows Fast/Ultrafast surcharge, and **Other** shows unsplit provider-reported costs.

- **Usage access** lets T3 Code read local history for the agents you allow. On desktop and web, **Limits** shows available balances even if another agent still needs permission. Open **Cost** or **Tokens** to answer pending requests. You can change your answer in **Settings → Providers → Usage access**. Grok Build, OpenCode Go, and Antigravity limits, Claude reset credits, and matching Claude limits to your account read the agent's sign-in, so they also wait for this permission.
- **Retention**: Servers keep scanned usage history for **92 days** by default (preserving Claude history after Claude's 30-day cleanup). Change `usageHistoryRetentionDays` in `<t3-home>/userdata/settings.json` (e.g. `365` or `"unlimited"`; views show up to 90 days).
- **Legacy Grok Build ACP**: Usage history stays visible for instances previously granted usage access.
- **Custom data directories**: Honors `CODEX_HOME`, `CLAUDE_CONFIG_DIR`, `GROK_HOME`, `PI_CODING_AGENT_DIR` / `PI_CODING_AGENT_SESSION_DIR`, `OPENCODE_DATA_DIR`, `ANTIGRAVITY_DATA_DIR`, and `XDG_DATA_HOME` (Muse). Use absolute or `~/` paths. Set `T3CODE_HOST_ID` to pin a container's host identity.
- **Exclusions**: Codex and Claude Code 2.0.63+ text-generation runs (titles, commits, PR text, review guides) are not included.

## Custom model prices and filtering

- In **Usage → Cost** or **Tokens**, use the environment and provider filters to choose which history to include. Open the environment menu and select **Model prices** to set prices per million tokens or map a model alias to another model. You can also click **Set price** on an unpriced model.
- **Provider discounts**: Set `"usagePriceFactors": { "claude": 0.8, "codex": 0.9 }` in `<t3-home>/userdata/settings.json` to pay 80% and 90% of the respective estimated list costs. Factors from 0 to 1 apply to all history for that provider on this environment, including speed, context and cache rates. Explicit model prices and provider-reported costs take precedence. Remove a factor to return to list estimates.
- **Claude organization discounts**: Set `"claudeOrganizationPriceFactors": { "Example Enterprise": 0.8 }` instead of a blanket Claude factor. T3 Code matches the exact organization name in a permitted Claude login and discounts only calls whose session owner has that organization's ID. Missing ownership, older transcripts and organizations no longer signed in are estimated at list price. This setting takes precedence over `usagePriceFactors.claude`.
- **Filter models**: Add `usageModelFilter` to `<t3-home>/userdata/settings.json` (applied before **Map to**):

```json
{
  "usageModelFilter": {
    "include": [{ "provider": "claude", "model": "orbit-1" }, { "model": "orbit-2" }],
    "exclude": [{ "model": "drift-9" }]
  }
}
```

## Subscription limits

On desktop and web, **Usage → Limits** shows all connected environments together. Each account has one row with its balances and reset times. Filters in **Cost** and **Tokens** do not affect this view.

- If several machines report the same account, T3 Code shows the latest reading once and names the machine that supplied it. Separate workspaces stay separate, even when they share an email.
- A **locked** balance becomes usable when the other limit clears. Its own refill can happen at a different time. **Last reported** means the reset time has passed. Refresh to get the current balance.
- To see how much quota you have used, turn on **Settings → General → Display → Show usage consumed**.
- Select **Use reset** beside a banked Codex or Claude credit and confirm to spend it. Claude resets are unavailable on macOS Keychain logins.
- **In chat**: Run `/usage-limits` in the composer to view the current model's snapshot without running the agent, or enable **Settings → Appearance → Thread details → Usage limits** (web/desktop). Drag the grip at an item's left edge to move it on the thread details card.
- **Provider notes**:
  - **OpenCode**: OpenCode 2 servers with usage reporting show Go allowances and Console budgets for the connected workspace. Local servers can also report Go usage from a Go API key (`OPENCODE_API_KEY`).
  - **Grok Build**: Reports monthly Auto + API quotas via `CURSOR_AUTH_TOKEN` or default-endpoint sign-in/`CURSOR_API_KEY`.
  - **Antigravity**: Google sign-ins report 5-hour and weekly limits through `agy usage` (Antigravity 1.5.22 or newer). Gemini has its own limits. Claude and GPT share a separate allowance. T3 Code matches the account across machines when each reports the same email. Without an email, the account can appear more than once.
  - **Muse Code**: Reports session/weekly limits after running in a thread (not persisted across restarts).
  - Pure API-key accounts generally do not report subscription limits.
- **Mobile widget**: Add the **Subscription usage** widget on iOS or Android to monitor Codex and Claude quotas from your home screen.

## Connect a CLIProxyAPI hub

Open **Settings → Providers → Usage providers → Add hub**, choose the environment, and enter the hub URL and management key. Pools Codex, Claude, and Grok accounts under **Usage → Limits** (including Codex **Use reset**). Configure the provider's endpoint to the same URL if you want threads to display that hub's limits.

## Connect an HTTP quota source

Open **Settings → Providers → Usage providers → Add HTTP source** with a GET endpoint (and optional bearer token) returning:

```json
{
  "version": 1,
  "accounts": [
    {
      "id": "primary",
      "label": "My coding plan",
      "providerInstanceId": "work-codex",
      "windows": [
        {
          "id": "monthly",
          "kind": "monthly",
          "label": "Monthly budget",
          "usedPercent": 35,
          "resetsAt": "2026-12-01T00:00:00Z"
        }
      ]
    }
  ]
}
```

`kind` is `session`, `weekly`, `monthly`, or `other`. Setting `providerInstanceId` binds the quota windows to that instance's thread details card.

## Read quotas from a local command

On the server, create `<t3-home>/userdata/usage-command.json` with, for example, `{ "label": "Work", "executable": "~/scripts/work-quota" }`. This is a local file, not a setting clients can edit. Use a trusted executable with an absolute or `~/` path. It runs as the server user with no arguments or shell on startup and each provider refresh, including automatic refreshes.

Print the same JSON as an HTTP quota source to stdout and exit successfully within 10 seconds. Only include account labels and balances you want connected clients to see. Nonzero exits, invalid responses and output over 1 MiB report an unavailable quota. Remove the file and refresh to stop using it.
