export async function browserFetch(
  page,
  network,
  { targetUrl, credentials, requestHeaderName = "x-custom" },
) {
  const nonce = `${Date.now()}-${Math.random().toString(36).slice(2)}`;
  const url = `${targetUrl}${targetUrl.includes("?") ? "&" : "?"}browserTest=${nonce}`;
  const result = await page.evaluate(
    async ({ url, credentials, requestHeaderName }) => {
      try {
        const response = await fetch(url, {
          method: "GET",
          mode: "cors",
          credentials,
          headers: { [requestHeaderName]: "browser" },
          cache: "no-store",
        });
        return {
          ok: true,
          status: response.status,
          type: response.type,
          body: await response.text(),
        };
      } catch (error) {
        return { ok: false, error: String(error?.message || error) };
      }
    },
    { url, credentials, requestHeaderName },
  );
  const matches = (exchange) => exchange.url.includes(`browserTest=${nonce}`);
  const preflight = await network.waitForExchange(
    (exchange) => matches(exchange) && exchange.method === "OPTIONS",
  );
  const actual = result.ok
    ? await network.waitForExchange(
        (exchange) => matches(exchange) && exchange.method === "GET",
      )
    : null;
  return { nonce, url, result, preflight, actual };
}

export async function captureWebSocket(page, network, wsBaseUrl) {
  const nonce = `${Date.now()}-${Math.random().toString(36).slice(2)}`;
  const url = `${wsBaseUrl}${wsBaseUrl.includes("?") ? "&" : "?"}browserTest=${nonce}`;
  const result = await page.evaluate(
    (url) =>
      new Promise((resolveResult) => {
        const socket = new WebSocket(url);
        let settled = false;
        const finish = (value) => {
          if (settled) {
            return;
          }
          settled = true;
          resolveResult(value);
        };
        const timer = setTimeout(() => {
          try {
            socket.close();
          } catch {
            // Ignore close failures during timeout cleanup.
          }
          finish({ ok: false, error: "websocket open timeout" });
        }, 5000);
        socket.onmessage = (event) => {
          clearTimeout(timer);
          const openPacket =
            typeof event.data === "string" ? event.data.slice(0, 160) : "[binary]";
          try {
            socket.close();
          } catch {
            // Ignore close failures.
          }
          finish({ ok: true, openPacket });
        };
        socket.onerror = () => {
          clearTimeout(timer);
          finish({ ok: false, error: "websocket error" });
        };
      }),
    url,
  );
  const handshake = await network.waitForWebSocketHandshake((entry) =>
    entry.url.includes(`browserTest=${nonce}`),
  );
  return { nonce, url, result, handshake };
}

export async function browserConnectScenario(page, options) {
  return page.evaluate(async (options) => {
    if (typeof window.io !== "function") {
      return { ok: false, error: "socket.io client bundle not loaded" };
    }
    const socket = window.io(options.baseUrl, {
      path: options.path,
      transports: options.transports,
      withCredentials: true,
      auth: options.auth,
      reconnection: false,
      timeout: 5000,
      forceNew: true,
      autoConnect: false,
    });
    const events = [];
    const connectErrors = [];
    socket.onAny((event, ...args) => {
      events.push({ event, args });
    });
    const connectResult = await new Promise((resolveConnect) => {
      const timer = setTimeout(
        () => resolveConnect({ ok: false, reason: "connect timeout" }),
        6500,
      );
      socket.once("connect", () => {
        clearTimeout(timer);
        resolveConnect({ ok: true, id: socket.id });
      });
      socket.once("connect_error", (error) => {
        clearTimeout(timer);
        connectErrors.push({
          message: error?.message ?? String(error),
          description: error?.description ?? null,
        });
        resolveConnect({
          ok: false,
          reason: "connect_error",
          message: error?.message ?? String(error),
        });
      });
      socket.connect();
    });
    if (!connectResult.ok) {
      socket.close();
      await new Promise((resolveDelay) => setTimeout(resolveDelay, 50));
      return { connectResult, connectErrors, events };
    }

    const engine = socket.io.engine;
    const initialTransport = engine.transport.name;
    const upgradeEvents = [];
    engine.on("upgrade", (transport) => upgradeEvents.push(transport.name));
    let upgradedTransport = initialTransport;
    if (
      options.transports.includes("polling") &&
      options.transports.includes("websocket")
    ) {
      upgradedTransport = await new Promise((resolveUpgrade) => {
        if (engine.transport.name === "websocket") {
          resolveUpgrade("websocket");
          return;
        }
        const timer = setTimeout(
          () => resolveUpgrade(engine.transport.name),
          4000,
        );
        engine.once("upgrade", (transport) => {
          clearTimeout(timer);
          resolveUpgrade(transport.name);
        });
      });
    }

    const emitAck = (event, ...payloads) =>
      new Promise((resolveAck) => {
        const timer = setTimeout(
          () => resolveAck({ timedOut: true }),
          4000,
        );
        const args = [event, ...payloads];
        args.push((error, ...rest) => {
          clearTimeout(timer);
          resolveAck({
            timedOut: false,
            error: error ? error.message ?? String(error) : null,
            args: rest,
          });
        });
        socket.timeout(3500).emit(...args);
      });

    const subscribe = await emitAck("subscribe", {
      type: "MESSAGE",
      event: "message",
    });
    const unsubscribe = await emitAck("unsubscribe", {
      type: "MESSAGE",
      event: "message",
    });
    const ping = await emitAck("ping");
    const localEvent = new Promise((resolveLocal) => {
      const timer = setTimeout(
        () => resolveLocal({ timedOut: true }),
        4000,
      );
      socket.once("local-check", (payload) => {
        clearTimeout(timer);
        resolveLocal({ timedOut: false, payload });
      });
    });
    const localEmit = await emitAck("local-emit", "local-check", [
      { from: "browser", transports: options.transports.join("+") },
    ]);
    const localEventResult = await localEvent;
    socket.close();
    await new Promise((resolveDelay) => setTimeout(resolveDelay, 100));

    return {
      ok: true,
      connectResult,
      connectErrors,
      socketId: connectResult.id,
      initialTransport,
      upgradedTransport,
      upgradeEvents,
      subscribe,
      unsubscribe,
      ping,
      localEmit,
      localEvent: localEventResult,
      events,
    };
  }, options);
}
