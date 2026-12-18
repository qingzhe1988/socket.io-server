export async function attachCdpNetwork(context, page) {
  const cdp = await context.newCDPSession(page);
  await cdp.send("Network.enable");
  const requests = new Map();
  const responseById = new Map();
  const extraInfoById = new Map();
  const webSocketUrls = new Map();
  const exchanges = [];
  const webSocketHandshakes = [];

  function pushBlockedExchange(requestId, failure) {
    if (responseById.has(requestId)) {
      const existing = responseById.get(requestId);
      existing.failed = failure.errorText || "failed";
      existing.corsError = failure.corsErrorStatus || null;
      return;
    }
    const request = requests.get(requestId);
    const extra = extraInfoById.get(requestId);
    if (!request || !extra) {
      return;
    }
    const exchange = {
      url: request.url,
      method: request.method,
      requestHeaders: request.headers,
      status: extra.statusCode,
      headers: extra.headers || {},
      blocked: true,
      failed: failure.errorText || "failed",
      corsError: failure.corsErrorStatus || null,
    };
    responseById.set(requestId, exchange);
    exchanges.push(exchange);
  }

  cdp.on("Network.requestWillBeSent", (event) => {
    requests.set(event.requestId, {
      url: event.request.url,
      method: event.request.method,
      headers: event.request.headers || {},
    });
  });
  cdp.on("Network.responseReceived", (event) => {
    if (responseById.has(event.requestId)) {
      return;
    }
    const request = requests.get(event.requestId) || { method: "?", url: event.response.url };
    const exchange = {
      url: event.response.url,
      method: request.method,
      requestHeaders: request.headers,
      status: event.response.status,
      headers: event.response.headers || {},
      resourceType: event.type,
    };
    responseById.set(event.requestId, exchange);
    exchanges.push(exchange);
  });
  cdp.on("Network.responseReceivedExtraInfo", (event) => {
    extraInfoById.set(event.requestId, {
      statusCode: event.statusCode,
      headers: event.headers || {},
    });
    if (requests.get(event.requestId)?.failedMarked) {
      pushBlockedExchange(event.requestId, requests.get(event.requestId).failedMarked);
    }
  });
  cdp.on("Network.loadingFailed", (event) => {
    const request = requests.get(event.requestId);
    if (!request) {
      return;
    }
    request.failedMarked = {
      errorText: event.errorText,
      corsErrorStatus: event.corsErrorStatus || null,
    };
    pushBlockedExchange(event.requestId, request.failedMarked);
  });
  cdp.on("Network.webSocketCreated", (event) => {
    webSocketUrls.set(event.requestId, event.url);
  });
  cdp.on("Network.webSocketHandshakeResponseReceived", (event) => {
    webSocketHandshakes.push({
      url: webSocketUrls.get(event.requestId) || event.response.url || "",
      status: event.response.status,
      headers: event.response.headers || {},
      requestHeaders: event.response.requestHeaders || {},
    });
  });

  async function waitForExchange(predicate, timeoutMs = 5000, startIndex = 0) {
    const deadline = Date.now() + timeoutMs;
    while (Date.now() < deadline) {
      const found = exchanges.slice(startIndex).find(predicate);
      if (found) {
        return found;
      }
      await new Promise((resolveSleep) => setTimeout(resolveSleep, 25));
    }
    return null;
  }

  async function waitForWebSocketHandshake(predicate, timeoutMs = 5000) {
    const deadline = Date.now() + timeoutMs;
    while (Date.now() < deadline) {
      const found = webSocketHandshakes.find(predicate);
      if (found) {
        return found;
      }
      await new Promise((resolveSleep) => setTimeout(resolveSleep, 25));
    }
    return null;
  }

  return { cdp, exchanges, webSocketHandshakes, waitForExchange, waitForWebSocketHandshake };
}
