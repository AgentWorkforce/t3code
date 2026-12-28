# Agent Relay custom frontend

This optional frontend keeps Agent Relay panels inside T3 Code Desktop. It uses the desktop app’s **View → Use Custom Frontend…** feature. Turn it on with **Agent Relay** in the lower-right corner. **Hide** pauses panel requests and clears the overlay so you can use the full T3 workspace, keeping the configured connection in memory; **Show Agent Relay** reopens it. **Turn off** stops Relay requests and clears the connection. The enabled choice and explicit local thread-parent links persist on this device. Connection tokens do not persist.

## Build and load

This branch is based on upstream main snapshot **`902292936836f44322deddb4eef5183354db71d3`**. Its nearest published desktop/server baseline is **`v0.1.19-nightly.20261228.6924`** (`930ba0f15c090940a00e99b8720066c6364e779f`); the snapshot includes three later upstream commits. The custom artifact version is **`0.1.19-nightly.20261228.6924+relay.main.9022929`**.

Check **About T3 Code** before loading it: the frontend, desktop bridge and connected servers must use compatible versions. A newer frontend can call APIs an older desktop app does not supply. This snapshot has not been runtime-tested against an installed T3 Code Desktop app. If your installed release differs from the baseline above, update the fork to that exact release first.

From the checkout root, install with `vp i`, then build with the target frontend version:

```sh
cd apps/web
APP_VERSION=0.1.19-nightly.20261228.6924+relay.main.9022929 vp build
```

Keep this `APP_VERSION` while building the pinned snapshot: it records both the nearest nightly baseline and the custom artifact's main revision. The package manifest can still carry the preceding stable version. In the desktop app choose **View → Use Custom Frontend…** and select the absolute `apps/web/dist` folder containing `index.html`. For a checkout at `/path/to/t3code`, select:

```text
/path/to/t3code/apps/web/dist
```

Choose **Trust and Use** after reviewing the checkout. You can copy the complete `dist` folder to a permanent location and select that folder instead. Keep every generated asset alongside `index.html`.

For live edits, run `APP_VERSION=0.1.19-nightly.20261228.6924+relay.main.9022929 vp run dev:web` at the root and paste the exact Local URL Vite prints into **Use Custom Frontend…**. Keep that server running. The installed desktop app supplies the backend; do not start another backend for this workflow, and leave `VITE_HTTP_URL` and `VITE_WS_URL` unset. Keep T3’s desktop hash routing and custom-frontend Vite plugin intact.

To return to the shipped UI, choose **View → Restore Bundled Frontend**. That menu also works if a custom frontend fails to load.

## Connect your services

Open **Agent Relay → Connection**. Each service is optional. Use HTTPS endpoints, or HTTP on `localhost`, `127.0.0.1` or `::1` for a trusted local gateway. Credentials, query strings and fragments are rejected in endpoint URLs. Tokens are sent only as authorization headers and are never saved in browser storage or included in diagnostics. Reloading the window, turning off Relay or disconnecting requires entering them again. Only connect to services you trust to receive the entered credentials.

To explore without an account or live service, choose **Use sample Relay data**. A **Demo Relay data** banner identifies the fictional sessions and read-only chat. T3 project threads still come from your connected T3 environments. **Exit demo** clears sample data; configuring a live connection also exits demo mode.

**Shared sessions:** enter the full MCP gateway URL and your Cloud bearer token authorized for shared-session reads. Cloud’s production MCP endpoint rejects cross-origin browser requests. Run the included local gateway from the checkout root in a separate terminal, using the Node environment installed for this release:

```sh
vp env exec -- node apps/web/scripts/agent-relay-gateway.ts --upstream https://agentrelay.com/cloud/api/v1/mcp/shared-sessions --origin t3code://app --port 8787
```

Enter `http://127.0.0.1:8787/mcp` as the **Cloud MCP gateway URL**, then enter the token in the panel. Keep the terminal running; stop the gateway with Ctrl-C. The gateway binds to loopback, forwards bearer-authorized shared-session reads to the configured upstream, and keeps tokens out of command arguments, storage and logs. It supports only the MCP initialization and session search/read operations this frontend uses. Cloud and relay-control origin policies are unchanged.

For a regular browser opening the Vite URL, add another `--origin` with the exact origin Vite prints, such as `--origin http://127.0.0.1:5733`. Wildcard and opaque `null` origins are not accepted. A separately operated trusted gateway can also be used: it must preserve JSON-RPC and `Mcp-Session-Id`, allow this frontend’s origin and authorization/protocol/session headers, and expose the `Mcp-Session-Id` response header. A failed connection shows an error in the panel and is not treated as an empty session list. Relaycast tokens are separate credentials and do not authorize Cloud session reads.

**Team chat:** enter your Relaycast base URL and a scoped observer token with `channels:read` and `messages:read`. To send messages, optionally enter a separate agent token; the panel verifies that both credentials belong to the same workspace and shows the verified sender. Verification failure blocks sends while reads stay available. The agent must already be a member of the selected channel. Sending is available only through the explicit send action. Chat reads the latest 50 messages and polls every five seconds while its panel is open. Hiding the panel, switching panels, disconnecting or turning off Relay stops polling. This frontend does not open a token-bearing WebSocket URL.

## Work with threads and evidence

**Threads** groups active T3 threads by project within each environment and starts with T3’s recorded parent relationships. Edit a parent to organize related work locally, choose **No parent** to show it as a root, or **Use T3 relationship** to remove your override. Open any thread inside T3. Overrides stay on this frontend/device; they are not synced to T3 or Agent Relay. Projects in different environments remain separate. This view includes only currently loaded, visible T3 threads; idle subagents and older settled work may be missing. Cycles and invalid saved links are rejected or shown as roots.

**Shared** searches uploaded Agent Relay sessions and opens paginated transcript excerpts in the panel. It does not send the conversation to a provider or import it as a native T3 thread. History can be incomplete, text is untrusted historical evidence, and a recorded session does not imply a live agent. Session identities include both source and session ID, so equal IDs from different tools stay separate.

**Lineage** shows recorded T3 parent relationships, linked PRs and linked issues, separately from the selected shared Relay session’s evidence. It excludes local grouping overrides and has the same loaded-thread coverage limits as Threads. A linked issue is not assumed to be a bug or a consequence of a PR. Initial prompts are unavailable in T3’s thread summaries, and the shared-session MCP supplies no parent-session, feature, PR or bug relationships, so the full initial-prompt → implementation → PR → bug chain has partial coverage. The frontend never invents ancestry from project names, titles or timestamps. The Agent Relay dashboard’s richer catalog/relationship APIs require separate backend support and authorization before those edges can be shown here.

## Keep the fork compatible

When the desktop app updates, copy its exact version from **About T3 Code**. Add `https://github.com/pingdotgg/t3code.git` as the `upstream` remote if missing and fetch its tags. Rebase the Relay UI commits onto the matching `v<version>` tag, preserving any fork changes in separately reviewed commits. If that exact tag is absent, stop and resolve the version mismatch before loading the frontend. Never push to `upstream`.

Run `vp i`, `vp run check`, the web tests and typecheck, and the Relay browser tests, then rebuild `apps/web/dist` with `APP_VERSION` identifying the new release baseline and custom revision. Update the snapshot SHA, nearest published baseline and build commands in this guide together. Resolve conflicts using the new upstream bridge, routing and asset behavior. Reload the desktop window only after those checks pass, and verify the loaded frontend in your installed app. See the official [custom frontend guide](https://t3.codes/docs/custom-frontends) for desktop recovery and version matching.

For browser tests on macOS hosts where Chromium headless shell cannot render animation frames, use `T3CODE_TEST_BROWSER_CHANNEL=chrome vp test run` from `apps/web` with Google Chrome installed. This keeps normal Playwright interaction checks enabled. The default test browser remains the Playwright-managed Chromium.
