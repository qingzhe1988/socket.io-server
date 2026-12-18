import {
  assertCorsHeaderMapEqual,
  assertHeaderMapEqual,
  assertNoCorsHeaders,
  normalizeHeaders,
  pickCorsHeaders,
} from "./assertions.mjs";
import { browserConnectScenario } from "./browser-actions.mjs";
import {
  assertConnectError,
  assertGatewayFlow,
  captureResponse,
} from "./scenario-support.mjs";

function wsBaseUrl(host) {
  return `ws://127.0.0.1:${host.port}/socket/?EIO=4&transport=websocket`;
}

function adaptOrigin(responseFixture, origin) {
  const headers = {};
  for (const [key, value] of Object.entries(responseFixture.headers)) {
    headers[key] = value.replaceAll("https://a.example", origin);
  }
  return { ...responseFixture, headers };
}

function findSocketWebSocketHandshake(network) {
  return (
    network.webSocketHandshakes.find(
      (entry) =>
        entry.url.includes("/socket/") && entry.url.includes("transport=websocket"),
    ) || null
  );
}

export async function runWildcardWsFirstScenario(env) {
  const { host, fixture, runScenario } = env;
  const expected = fixture.wildcardWithCredentials;

  await runScenario("browser.gatewayApi.wsFirst.withCredentials.corsWildcard", async (ctx) => {
    const result = await env.withPage(env.allowedServer, async ({ page, network }) => {
      const connected = await browserConnectScenario(page, {
        baseUrl: host.url,
        path: "/socket",
        transports: ["websocket"],
        auth: { token: "valid-token", oid: "company-1", clientType: "console-main" },
      });
      return { connected, handshake: findSocketWebSocketHandshake(network) };
    });
    assertGatewayFlow(ctx, result.connected, {
      label: "ws-first",
      transports: ["websocket"],
    });
    ctx.check(result.handshake !== null, "ws-first WebSocket handshake not captured");
    ctx.check(result.handshake.status === 101, `ws-first WebSocket status expected 101, got ${result.handshake.status}`);
    assertCorsHeaderMapEqual(
      expected.handshake.headers,
      result.handshake.headers,
      "ws-first WebSocket handshake",
    );
    captureResponse(ctx, {
      label: "wildcard+credentials websocket handshake",
      source: "chromium-cdp",
      request: { method: "GET", url: result.handshake.url, origin: env.allowedServer.origin, upgrade: "websocket" },
      status: result.handshake.status,
      headers: result.handshake.headers,
    });
    return {
      socketId: result.connected.socketId,
      initialTransport: result.connected.initialTransport,
    };
  });
}

export async function runOriginArrayGatewayScenarios(env) {
  const { host, fixture, runScenario } = env;
  const expected = fixture.originArrayWithCredentials;

  await runScenario("browser.gatewayApi.pollingOnly.withCredentials", async (ctx) => {
    const result = await env.withPage(env.allowedServer, async ({ page }) =>
      browserConnectScenario(page, {
        baseUrl: host.url,
        path: "/socket",
        transports: ["polling"],
        auth: { token: "valid-token", oid: "company-1", clientType: "console-main" },
      }),
    );
    assertGatewayFlow(ctx, result, {
      label: "polling-only",
      transports: ["polling"],
    });
    return {
      socketId: result.socketId,
      initialTransport: result.initialTransport,
      upgradedTransport: result.upgradedTransport,
      subscribe: result.subscribe,
      unsubscribe: result.unsubscribe,
      ping: result.ping,
      localEmit: result.localEmit,
      localEvent: result.localEvent,
    };
  });

  await runScenario("browser.gatewayApi.pollingUpgrade.withCredentials", async (ctx) => {
    const result = await env.withPage(env.allowedServer, async ({ page, network }) => ({
      connected: await browserConnectScenario(page, {
        baseUrl: host.url,
        path: "/socket",
        transports: ["polling", "websocket"],
        auth: { token: "valid-token", oid: "company-1", clientType: "console-main" },
      }),
      handshake: findSocketWebSocketHandshake(network),
    }));
    assertGatewayFlow(ctx, result.connected, {
      label: "polling-upgrade",
      transports: ["polling", "websocket"],
      expectUpgrade: true,
    });
    ctx.check(result.handshake !== null, "upgrade WebSocket handshake not captured");
    ctx.check(result.handshake.status === 101, `upgrade WebSocket status expected 101, got ${result.handshake.status}`);
    const expectedUpgradeHandshake = adaptOrigin(
      expected.allowedHandshake,
      env.allowedServer.origin,
    );
    assertCorsHeaderMapEqual(
      expectedUpgradeHandshake.headers,
      result.handshake.headers,
      "allowed-origin upgrade WebSocket handshake",
    );
    const headers = normalizeHeaders(result.handshake.headers);
    if (headers.vary !== undefined) {
      ctx.check(headers.vary.includes("Origin"), `upgrade WebSocket vary expected Origin, got ${headers.vary}`);
    }
    captureResponse(ctx, {
      label: "origin-array allowed websocket upgrade handshake",
      source: "chromium-cdp",
      request: { method: "GET", url: result.handshake.url, origin: env.allowedServer.origin, upgrade: "websocket" },
      status: result.handshake.status,
      headers: result.handshake.headers,
    });
    return {
      socketId: result.connected.socketId,
      initialTransport: result.connected.initialTransport,
      upgradedTransport: result.connected.upgradedTransport,
      upgradeEvents: result.connected.upgradeEvents,
    };
  });

  await runScenario("browser.gatewayApi.invalidToken.polling", async (ctx) => {
    const result = await env.withPage(env.allowedServer, async ({ page }) =>
      browserConnectScenario(page, {
        baseUrl: host.url,
        path: "/socket",
        transports: ["polling"],
        auth: { token: "invalid", oid: "company-1" },
      }),
    );
    assertConnectError(ctx, result, {
      label: "invalid token polling",
      expectedMessage: "用户信息验证失败",
    });
    return { connectResult: result.connectResult, connectErrors: result.connectErrors };
  });

  await runScenario("browser.gatewayApi.invalidToken.websocket", async (ctx) => {
    const result = await env.withPage(env.allowedServer, async ({ page }) =>
      browserConnectScenario(page, {
        baseUrl: host.url,
        path: "/socket",
        transports: ["websocket"],
        auth: { token: "invalid", oid: "company-1" },
      }),
    );
    assertConnectError(ctx, result, {
      label: "invalid token websocket",
      expectedMessage: "用户信息验证失败",
    });
    return { connectResult: result.connectResult, connectErrors: result.connectErrors };
  });

  await runDisallowedOriginConnectScenario(env, {
    scenarioName: "browser.gatewayApi.disallowedOrigin.polling",
    expectedHandshake: expected.disallowedHandshake,
    site: env.blockedServer,
  });
}

export async function runDisallowedOriginConnectScenario(
  env,
  { scenarioName, expectedHandshake, site },
) {
  const { host, runScenario } = env;
  await runScenario(scenarioName, async (ctx) => {
    const result = await env.withPage(site, async ({ page, network }) => {
      const before = network.exchanges.length;
      const connected = await browserConnectScenario(page, {
        baseUrl: host.url,
        path: "/socket",
        transports: ["polling"],
        auth: { token: "valid-token", oid: "company-1" },
      });
      const handshake = await network.waitForExchange(
        (exchange) =>
          exchange.method === "GET" &&
          exchange.url.includes("/socket/") &&
          exchange.url.includes("transport=polling"),
        2000,
        before,
      );
      return { connected, handshake };
    });
    assertConnectError(ctx, result.connected, {
      label: scenarioName,
    });
    ctx.check(result.handshake !== null, `${scenarioName}: blocked polling handshake was not captured`);
    ctx.check(result.handshake.status === 200, `${scenarioName}: handshake status expected 200, got ${result.handshake.status}`);
    assertHeaderMapEqual(
      expectedHandshake.headers,
      result.handshake.headers,
      `${scenarioName} handshake`,
    );
    if (!Object.keys(normalizeHeaders(expectedHandshake.headers)).some((key) =>
      key.startsWith("access-control-"),
    )) {
      assertNoCorsHeaders(result.handshake.headers, `${scenarioName} handshake`);
    } else if (!normalizeHeaders(expectedHandshake.headers)["access-control-allow-origin"]) {
      ctx.check(
        !normalizeHeaders(result.handshake.headers)["access-control-allow-origin"],
        `${scenarioName}: disallowed handshake unexpectedly set allow-origin`,
      );
    }
    captureResponse(ctx, {
      label: `${scenarioName} blocked polling handshake`,
      source: "chromium-cdp",
      request: { method: "GET", url: result.handshake.url, origin: site.origin },
      status: result.handshake.status,
      headers: result.handshake.headers,
    });
    return {
      connectResult: result.connected.connectResult,
      connectErrors: result.connected.connectErrors,
      capturedCorsHeaders: pickCorsHeaders(result.handshake.headers),
    };
  });
}
