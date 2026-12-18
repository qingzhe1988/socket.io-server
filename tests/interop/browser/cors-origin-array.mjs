import {
  assertFixtureHandshake,
  assertFixturePreflight,
  assertHeaderMapEqual,
  normalizeHeaders,
} from "./assertions.mjs";
import { browserFetch, captureWebSocket } from "./browser-actions.mjs";
import {
  adaptOrigin,
  captureApiHandshake,
  captureApiPreflight,
  POLLING_PATH,
} from "./cors-support.mjs";
import { captureResponse } from "./scenario-support.mjs";

export async function runOriginArrayCors(env) {
  const { host, api, fixture, runScenario, allowedServer, blockedServer } = env;
  const expected = fixture.originArrayWithCredentials;

  await runScenario("cors.originArray.allowedPreflight.api", async (ctx) => {
    const response = await captureApiPreflight(api, "https://a.example");
    assertFixturePreflight(expected.allowedPreflight, response);
    captureResponse(ctx, {
      label: "origin-array allowed preflight",
      source: "playwright-api",
      request: {
        method: "OPTIONS",
        url: `${host.url}${POLLING_PATH}`,
        origin: "https://a.example",
        requestHeaders: "x-custom",
      },
      status: response.status,
      headers: response.headers,
      body: response.body,
    });
  });

  await runScenario("cors.originArray.allowedHandshake.api", async (ctx) => {
    const response = await captureApiHandshake(api, "https://a.example");
    assertFixtureHandshake(expected.allowedHandshake, response);
    captureResponse(ctx, {
      label: "origin-array allowed polling handshake",
      source: "playwright-api",
      request: {
        method: "GET",
        url: `${host.url}${POLLING_PATH}`,
        origin: "https://a.example",
      },
      status: response.status,
      headers: response.headers,
      body: response.body,
    });
  });

  await runScenario("cors.originArray.disallowedPreflight.api", async (ctx) => {
    const response = await captureApiPreflight(api, "https://evil.example");
    assertFixturePreflight(expected.disallowedPreflight, response);
    captureResponse(ctx, {
      label: "origin-array disallowed preflight",
      source: "playwright-api",
      request: {
        method: "OPTIONS",
        url: `${host.url}${POLLING_PATH}`,
        origin: "https://evil.example",
        requestHeaders: "x-custom",
      },
      status: response.status,
      headers: response.headers,
      body: response.body,
    });
  });

  await runScenario("cors.originArray.disallowedHandshake.api", async (ctx) => {
    const response = await captureApiHandshake(api, "https://evil.example");
    assertFixtureHandshake(expected.disallowedHandshake, response);
    ctx.check(
      !normalizeHeaders(response.headers)["access-control-allow-origin"],
      "origin-array disallowed handshake unexpectedly set allow-origin",
    );
    captureResponse(ctx, {
      label: "origin-array disallowed polling handshake",
      source: "playwright-api",
      request: {
        method: "GET",
        url: `${host.url}${POLLING_PATH}`,
        origin: "https://evil.example",
      },
      status: response.status,
      headers: response.headers,
      body: response.body,
    });
  });

  await runScenario("cors.originArray.allowed.browser", async (ctx) => {
    const outcome = await env.withPage(allowedServer, async ({ page, network }) =>
      browserFetch(page, network, {
        targetUrl: `${host.url}${POLLING_PATH}`,
        credentials: "include",
      }),
    );
    ctx.check(
      outcome.result.ok === true,
      `allowed-origin browser fetch failed: ${outcome.result.error}`,
    );
    ctx.check(
      outcome.result.body.startsWith("0"),
      `allowed-origin handshake body: ${outcome.result.body.slice(0, 40)}`,
    );
    ctx.check(outcome.preflight !== null, "allowed-origin browser preflight not observed");
    ctx.check(outcome.actual !== null, "allowed-origin browser handshake not observed");
    assertHeaderMapEqual(
      adaptOrigin(expected.allowedPreflight, allowedServer.origin).headers,
      outcome.preflight.headers,
      "allowed-origin browser preflight",
    );
    assertHeaderMapEqual(
      adaptOrigin(expected.allowedHandshake, allowedServer.origin).headers,
      outcome.actual.headers,
      "allowed-origin browser handshake",
    );
    captureResponse(ctx, {
      label: "origin-array allowed preflight (local allowed origin)",
      source: "chromium-cdp",
      request: {
        method: outcome.preflight.method,
        url: outcome.preflight.url,
        origin: allowedServer.origin,
        credentials: "include",
        requestHeaders: "x-custom",
      },
      status: outcome.preflight.status,
      headers: outcome.preflight.headers,
    });
    captureResponse(ctx, {
      label: "origin-array allowed polling handshake (local allowed origin)",
      source: "chromium-cdp",
      request: {
        method: outcome.actual.method,
        url: outcome.actual.url,
        origin: allowedServer.origin,
        credentials: "include",
      },
      status: outcome.actual.status,
      headers: outcome.actual.headers,
    });
  });

  await runScenario("cors.originArray.disallowed.browser", async (ctx) => {
    const outcome = await env.withPage(blockedServer, async ({ page, network }) =>
      browserFetch(page, network, {
        targetUrl: `${host.url}${POLLING_PATH}`,
        credentials: "include",
      }),
    );
    ctx.check(
      outcome.result.ok === false,
      "disallowed-origin browser fetch unexpectedly succeeded",
    );
    ctx.check(
      outcome.preflight !== null,
      "disallowed-origin browser preflight not observed",
    );
    assertHeaderMapEqual(
      expected.disallowedPreflight.headers,
      outcome.preflight.headers,
      "disallowed-origin browser preflight",
    );
    captureResponse(ctx, {
      label: "origin-array disallowed preflight (blocked origin)",
      source: "chromium-cdp",
      request: {
        method: outcome.preflight.method,
        url: outcome.preflight.url,
        origin: blockedServer.origin,
        credentials: "include",
        requestHeaders: "x-custom",
      },
      status: outcome.preflight.status,
      headers: outcome.preflight.headers,
    });
  });

  await runScenario("cors.originArray.disallowedWebSocket.cdp", async (ctx) => {
    const captured = await env.withPage(blockedServer, async ({ page, network }) =>
      captureWebSocket(
        page,
        network,
        `ws://127.0.0.1:${host.port}/socket/?EIO=4&transport=websocket`,
      ),
    );
    ctx.check(
      captured.result.ok === true,
      `disallowed-origin WebSocket failed: ${captured.result.error}`,
    );
    ctx.check(
      captured.handshake !== null,
      "disallowed-origin WebSocket handshake not captured",
    );
    ctx.check(
      captured.handshake.status === 101,
      `disallowed-origin WebSocket status expected 101, got ${captured.handshake.status}`,
    );
    const headers = normalizeHeaders(captured.handshake.headers);
    ctx.check(
      !headers["access-control-allow-origin"],
      "disallowed-origin WebSocket unexpectedly set allow-origin",
    );
    ctx.check(
      headers["access-control-allow-credentials"] === "true",
      "disallowed-origin WebSocket missing allow-credentials",
    );
    if (headers.vary) {
      ctx.check(
        headers.vary.includes("Origin"),
        `disallowed-origin WebSocket vary expected Origin, got ${headers.vary}`,
      );
    }
    captureResponse(ctx, {
      label: "origin-array disallowed websocket handshake",
      source: "chromium-cdp",
      request: {
        method: "GET",
        url: captured.handshake.url,
        origin: blockedServer.origin,
        upgrade: "websocket",
      },
      status: captured.handshake.status,
      headers: captured.handshake.headers,
    });
  });
}
