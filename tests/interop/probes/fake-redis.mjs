function patternToRegExp(pattern) {
  const escaped = pattern.replace(/[.+?^${}()|[\]\\]/g, "\\$&").replace(/\*/g, ".*");
  return new RegExp(`^${escaped}$`);
}

export class FakeRedisBus {
  constructor() {
    this.patternSubs = [];
    this.channelSubs = new Map();
    this.published = [];
    this._clientSeq = 0;
  }

  createClient() {
    return new FakeRedisClient(this);
  }

  addPattern(pattern, handler, owner) {
    this.patternSubs.push({ pattern, regex: patternToRegExp(pattern), handler, owner });
  }

  removePattern(pattern, handler, owner) {
    this.patternSubs = this.patternSubs.filter(
      (sub) => !(sub.pattern === pattern && sub.owner === owner && (!handler || sub.handler === handler))
    );
  }

  addChannel(channel, handler, owner) {
    if (!this.channelSubs.has(channel)) this.channelSubs.set(channel, []);
    this.channelSubs.get(channel).push({ handler, owner });
  }

  removeChannel(channel, handler, owner) {
    const list = this.channelSubs.get(channel);
    if (!list) return;
    const remaining = list.filter(
      (sub) => !(sub.owner === owner && (!handler || sub.handler === handler))
    );
    if (remaining.length) this.channelSubs.set(channel, remaining);
    else this.channelSubs.delete(channel);
  }

  numSub(channel) {
    return this.channelSubs.get(channel)?.length || 0;
  }

  publish(channel, payload, publisher) {
    const buffer = Buffer.isBuffer(payload) ? payload : Buffer.from(String(payload));
    this.published.push({ channel, payload: buffer, publisher });
    queueMicrotask(() => {
      const channelBuffer = Buffer.from(channel);
      const patterns = [...this.patternSubs];
      for (const sub of patterns) {
        if (sub.regex.test(channel)) sub.handler(buffer, channelBuffer);
      }
      const channelSubs = [...(this.channelSubs.get(channel) || [])];
      for (const sub of channelSubs) {
        sub.handler(buffer, channelBuffer);
      }
    });
  }

  clearPublished() {
    this.published.length = 0;
  }
}

export class FakeRedisClient {
  constructor(bus) {
    this.bus = bus;
    this.id = ++bus._clientSeq;
    this.isCluster = false;
    this.errorListeners = [];
    this.subscriptions = new Map();
    this.patternSubscriptions = [];
    // Mark as redis@4-style for @socket.io/redis-adapter (pSubscribe path) and util PUBSUB.
    this.sSubscribe = () => Promise.resolve();
    this.sUnsubscribe = () => Promise.resolve();
    this.sPublish = () => Promise.resolve(0);
  }

  pSubscribe(pattern, handler) {
    this.bus.addPattern(pattern, handler, this);
    this.patternSubscriptions.push({ pattern, handler });
    return Promise.resolve();
  }

  pUnsubscribe(pattern, handler) {
    this.bus.removePattern(pattern, handler, this);
    this.patternSubscriptions = this.patternSubscriptions.filter(
      (sub) => !(sub.pattern === pattern && (!handler || sub.handler === handler))
    );
    return Promise.resolve();
  }

  subscribe(channels, handler) {
    const list = Array.isArray(channels) ? channels : [channels];
    for (const channel of list) {
      this.bus.addChannel(channel, handler, this);
      this.subscriptions.set(channel, handler);
    }
    return Promise.resolve();
  }

  unsubscribe(channels, handler) {
    const list = Array.isArray(channels) ? channels : [channels];
    for (const channel of list) {
      const registered = this.subscriptions.get(channel);
      this.bus.removeChannel(channel, handler || registered, this);
      this.subscriptions.delete(channel);
    }
    return Promise.resolve();
  }

  publish(channel, payload) {
    this.bus.publish(channel, payload, this);
    return Promise.resolve(1);
  }

  on(event, listener) {
    if (event === "error") this.errorListeners.push(listener);
    return this;
  }

  off(event, listener) {
    if (event === "error") {
      this.errorListeners = this.errorListeners.filter((item) => item !== listener);
    }
    return this;
  }

  listenerCount(event) {
    return event === "error" ? this.errorListeners.length : 0;
  }

  sendCommand(args) {
    const [command, arg, channel] = args;
    if (String(command).toUpperCase() === "PUBSUB" && String(arg).toUpperCase() === "NUMSUB") {
      return Promise.resolve([channel, this.bus.numSub(channel)]);
    }
    return Promise.reject(new Error(`FakeRedisClient.sendCommand unsupported: ${JSON.stringify(args)}`));
  }

  send_command(command, args, callback) {
    if (String(command).toUpperCase() === "PUBSUB" && String(args[0]).toUpperCase() === "NUMSUB") {
      const result = [args[1], this.bus.numSub(args[1])];
      if (typeof callback === "function") {
        queueMicrotask(() => callback(null, result));
        return undefined;
      }
      return Promise.resolve(result);
    }
    const error = new Error(`FakeRedisClient.send_command unsupported: ${command}`);
    if (typeof callback === "function") {
      queueMicrotask(() => callback(error));
      return undefined;
    }
    return Promise.reject(error);
  }
}
