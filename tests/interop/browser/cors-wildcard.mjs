import {
  assertFixtureHandshake,
  assertFixturePreflight,
  assertHeaderMapEqual,
} from "./assertions.mjs";
import { browserFetch } from "./browser-actions.mjs";
import {
  captureApiHandshake,
  captureApiPreflight,
  POLLING_PATH,
} from "./cors-support.mjs";
import { captureResponse } from "./scenario-support.mjs";

export async function runWildcardCors(env) {
  const { host, api, fixture, runScenario } = env;
  const expected = fixture.wildcardWithCredentials;

  await runScenario("cors.wildcardWithCredentials.preflight.api", async (ctx) => {
    const response = await captureApiPreflight(api, "https://client.example");
    assertFixturePreflight(expected.preflight, response);
    captureResponse(ctx, {
      label: "wildcard+credentials preflight",
      source: "playwright-api",
      request: {
        method: "OPTIONS",
        url: `${host.url}${POLLING_PATH}`,
        origin: "https://client.example",
        requestHeaders: "x-custom",
      },
      status: response.status,
      headers: response.headers,
      body: response.body,
    });
  });

  await runScenario("cors.wildcardWithCredentials.handshake.api", async (ctx) => {
    const response = await captureApiHandshake(api, "https://client.example");
    assertFixtureHandshake(expected.handshake, response);
    captureResponse(ctx, {
      label: "wildcard+credentials polling handshake",
      source: "playwright-api",
      request: {
        method: "GET",
        url: `${host.url}${POLLING_PATH}`,
        origin: "https://client.example",
      },
      status: response.status,
      headers: response.headers,
      body: response.body,
    });
  });

  await runScenario(
    "cors.wildcardWithCredentials.preflightAndHandshake.browser",
    async (ctx) => {
      const outcome = await env.withPage(env.allowedServer, async ({ page, network }) =>
        browserFetch(page, network, {
          targetUrl: `${host.url}${POLLING_PATH}`,
          credentials: "omit",
        }),
      );
      ctx.check(
        outcome.result.ok === true,
        `wildcard browser fetch failed: ${outcome.result.error}`,
      );
      ctx.check(
        outcome.result.body.startsWith("0"),
        `wildcard browser handshake body: ${outcome.result.body.slice(0, 40)}`,
      );
      ctx.check(outcome.preflight !== null, "wildcard browser preflight not observed");
      ctx.check(outcome.actual !== null, "wildcard browser handshake not observed");
      assertHeaderMapEqual(
        expected.preflight.headers,
        outcome.preflight.headers,
        "wildcard browser preflight",
      );
      assertHeaderMapEqual(
        expected.handshake.headers,
        outcome.actual.headers,
        "wildcard browser handshake",
      );
      captureResponse(ctx, {
        label: "wildcard+credentials preflight",
        source: "chromium-cdp",
        request: {
          method: outcome.preflight.method,
          url: outcome.preflight.url,
          origin: env.allowedServer.origin,
          requestHeaders: "x-custom",
        },
        status: outcome.preflight.status,
        headers: outcome.preflight.headers,
      });
      captureResponse(ctx, {
        label: "wildcard+credentials polling handshake",
        source: "chromium-cdp",
        request: {
          method: outcome.actual.method,
          url: outcome.actual.url,
          origin: env.allowedServer.origin,
        },
        status: outcome.actual.status,
        headers: outcome.actual.headers,
      });
    },
  );

  await runScenario(
    "cors.wildcardWithCredentials.credentialedFetch.browser",
    async (ctx) => {
      const captured = await env.withPage(env.allowedServer, async ({ page, network }) => ({
        outcome: await browserFetch(page, network, {
          targetUrl: `${host.url}${POLLING_PATH}`,
          credentials: "include",
        }),
        network,
      }));
      const { outcome } = captured;
      ctx.check(
        outcome.result.ok === false,
        "wildcard+credentials fetch with include unexpectedly succeeded",
      );
      ctx.check(
        outcome.preflight !== null,
        "wildcard+credentials browser preflight not observed",
      );
      assertHeaderMapEqual(
        expected.preflight.headers,
        outcome.preflight.headers,
        "wildcard+credentials credentialed preflight",
      );
      ctx.check(
        !captured.network.exchanges.some(
          (exchange) =>
            exchange.url.includes(`browserTest=${outcome.nonce}`) &&
            exchange.method === "GET",
        ),
        "wildcard+credentials browser sent actual request despite credential CORS rejection",
      );
      captureResponse(ctx, {
        label: "wildcard+credentials credentialed preflight (blocked by browser)",
        source: "chromium-cdp",
        request: {
          method: outcome.preflight.method,
          url: outcome.preflight.url,
          origin: env.allowedServer.origin,
          credentials: "include",
        },
        status: outcome.preflight.status,
        headers: outcome.preflight.headers,
      });
    },
  );
}
