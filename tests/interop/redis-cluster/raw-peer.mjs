import { requireFromInterop, sleep } from "./runtime.mjs";

const Redis = requireFromInterop("ioredis-5-3-1");
const notepack = requireFromInterop("notepack.io");

function toBuffer(value) {
  if (Buffer.isBuffer(value)) {
    return value;
  }
  if (value instanceof Uint8Array) {
    return Buffer.from(value);
  }
  if (typeof value === "string") {
    return Buffer.from(value);
  }
  return Buffer.from(String(value));
}

function decodePayload(payload) {
  if (payload.length === 0) {
    return null;
  }
  if (payload[0] === 0x7b) {
    return JSON.parse(payload.toString("utf8"));
  }
  return notepack.decode(payload);
}

export function encodeNotepack(value) {
  return notepack.encode(value);
}

export class RawRedisPeer {
  constructor({ host, port, key = "socket.io", nsp = "/", subscribeRequest = true, subscribeResponse = true, subscribeBroadcast = false }) {
    this.host = host;
    this.port = port;
    this.key = key;
    this.nsp = nsp;
    this.subscribeRequest = subscribeRequest;
    this.subscribeResponse = subscribeResponse;
    this.subscribeBroadcast = subscribeBroadcast;
    this.broadcastChannel = `${key}#${nsp}#`;
    this.broadcastPattern = `${this.broadcastChannel}*`;
    this.requestChannel = `${key}-request#${nsp}#`;
    this.responseChannel = `${key}-response#${nsp}#`;
    this.responsePattern = `${this.responseChannel}*`;
    this.messages = [];
    this.waiters = [];
    this.pub = null;
    this.sub = null;
  }

  async connect() {
    const options = {
      host: this.host,
      port: this.port,
      lazyConnect: true,
      connectTimeout: 2000,
      maxRetriesPerRequest: 1,
      enableOfflineQueue: false,
      retryStrategy: () => null,
    };
    this.pub = new Redis(options);
    this.sub = new Redis(options);
    this.pub.on("error", () => {});
    this.sub.on("error", () => {});
    await this.pub.connect();
    await this.sub.connect();
    this.sub.on("messageBuffer", (channel, payload) => {
      this.record({
        channel: toBuffer(channel).toString("utf8"),
        pattern: null,
        raw: toBuffer(payload),
      });
    });
    this.sub.on("pmessageBuffer", (pattern, channel, payload) => {
      this.record({
        channel: toBuffer(channel).toString("utf8"),
        pattern: toBuffer(pattern).toString("utf8"),
        raw: toBuffer(payload),
      });
    });
    if (this.subscribeRequest) {
      await this.sub.subscribe(this.requestChannel);
    }
    if (this.subscribeResponse) {
      await this.sub.psubscribe(this.responsePattern);
    }
    if (this.subscribeBroadcast) {
      await this.sub.psubscribe(this.broadcastPattern);
    }
    return this;
  }

  record(message) {
    let value;
    let decodeError = null;
    try {
      value = decodePayload(message.raw);
    } catch (error) {
      decodeError = error?.message || String(error);
    }
    const entry = { ...message, value, decodeError, receivedAt: Date.now() };
    this.messages.push(entry);
    if (this.messages.length > 500) {
      this.messages.shift();
    }
    const remaining = [];
    for (const waiter of this.waiters) {
      let matched = null;
      for (let index = waiter.from; index < this.messages.length; index++) {
        const candidate = this.messages[index];
        try {
          if (waiter.predicate(candidate)) {
            matched = candidate;
            break;
          }
        } catch {
          // ignore predicate errors while scanning
        }
      }
      if (matched) {
        clearTimeout(waiter.timer);
        waiter.resolve(matched);
      } else {
        remaining.push(waiter);
      }
    }
    this.waiters = remaining;
  }

  mark() {
    return this.messages.length;
  }

  waitForMessage(predicate, { timeoutMs = 4000, from = 0, label = "Redis message" } = {}) {
    for (let index = from; index < this.messages.length; index++) {
      const candidate = this.messages[index];
      try {
        if (predicate(candidate)) {
          return Promise.resolve(candidate);
        }
      } catch {
        // ignore
      }
    }
    return new Promise((resolve, reject) => {
      const waiter = {
        predicate,
        from,
        resolve,
        timer: setTimeout(() => {
          this.waiters = this.waiters.filter((entry) => entry !== waiter);
          const recent = this.messages.slice(-6).map((message) => ({
            channel: message.channel,
            type: message.value?.type,
            requestId: message.value?.requestId,
            decodeError: message.decodeError,
          }));
          reject(
            new Error(
              `Timed out after ${timeoutMs}ms waiting for ${label}; recent messages=${JSON.stringify(recent)}`,
            ),
          );
        }, timeoutMs),
      };
      this.waiters.push(waiter);
    });
  }

  async publishRaw(channel, payload) {
    return this.pub.publish(channel, payload);
  }

  async publishJson(channel, value) {
    return this.publishRaw(channel, Buffer.from(JSON.stringify(value), "utf8"));
  }

  async publishNotepack(channel, value) {
    return this.publishRaw(channel, notepack.encode(value));
  }

  async close() {
    try {
      if (this.sub) {
        await Promise.race([this.sub.quit(), sleep(1000)]);
      }
    } catch {
      // ignore
    }
    try {
      if (this.pub) {
        await Promise.race([this.pub.quit(), sleep(1000)]);
      }
    } catch {
      // ignore
    }
    try {
      this.sub?.disconnect();
      this.pub?.disconnect();
    } catch {
      // ignore
    }
    for (const waiter of this.waiters) {
      clearTimeout(waiter.timer);
    }
    this.waiters = [];
  }
}
