// Browser client for the real Vestitor HTTP service. The Rust process serves
// this module and the API from the same origin, so no backend URL or CORS setup
// is needed.

const getJson = async (path) => {
  const response = await fetch(path, {
    headers: { accept: 'application/json' },
    cache: 'no-store',
  });
  if (!response.ok) {
    throw new Error(`${path} returned HTTP ${response.status}`);
  }
  return response.json();
};

export class LiveService {
  #listeners = new Set();
  #connectionListeners = new Set();
  #healthListeners = new Set();
  #source = null;
  #healthTimer = null;
  #health;

  constructor(config, recent, health) {
    this.config = config;
    this.sources = config.sources;
    this.events = recent.events;
    this.#health = health;
    this.paused = true;
    this.connection = 'paused';
  }

  static async load() {
    const [config, recent, health] = await Promise.all([
      getJson('./config'),
      getJson('./recent?n=200'),
      getJson('./health'),
    ]);
    return new LiveService(config, recent, health);
  }

  subscribe(listener) {
    this.#listeners.add(listener);
    return () => this.#listeners.delete(listener);
  }

  subscribeConnection(listener) {
    this.#connectionListeners.add(listener);
    return () => this.#connectionListeners.delete(listener);
  }

  subscribeHealth(listener) {
    this.#healthListeners.add(listener);
    return () => this.#healthListeners.delete(listener);
  }

  snapshot() {
    return this.#health;
  }

  start() {
    if (this.#source) return;
    this.paused = false;
    this.#setConnection('connecting');

    const source = new EventSource('./stream');
    this.#source = source;
    source.addEventListener('open', () => {
      if (this.#source !== source) return;
      this.#setConnection('live');
      // Close the tiny gap between the initial /recent request and the SSE
      // subscription. Merging by id makes this safe when nothing was missed.
      this.#refreshRecent();
    });
    source.addEventListener('event', (message) => this.#receive('event', message));
    source.addEventListener('update', (message) => this.#receive('update', message));
    source.addEventListener('error', () => {
      if (this.#source === source && !this.paused) this.#setConnection('reconnecting');
    });

    this.#healthTimer ??= setInterval(() => this.#refreshHealth(), 10_000);
  }

  pause() {
    this.paused = true;
    this.#source?.close();
    this.#source = null;
    this.#setConnection('paused');
  }

  #receive(kind, message) {
    try {
      const payload = JSON.parse(message.data);
      const actualKind = payload.kind ?? kind;
      delete payload.kind;
      this.#upsert(actualKind, payload);
    } catch (error) {
      console.error('Could not parse stream event', error);
    }
  }

  #upsert(kind, event, notify = true) {
    const index = this.events.findIndex((candidate) => candidate.id === event.id);
    const changed = index < 0 || JSON.stringify(this.events[index]) !== JSON.stringify(event);
    if (!changed) return;
    if (index >= 0) this.events[index] = event;
    else this.events.unshift(event);
    this.events.sort((a, b) => Date.parse(b.ts_ingested) - Date.parse(a.ts_ingested));
    this.events.length = Math.min(this.events.length, this.config.recent_capacity);
    if (notify) {
      for (const listener of this.#listeners) listener(index >= 0 ? 'update' : kind, event);
    }
  }

  async #refreshRecent() {
    // Remember the state that existed when the request started. If SSE changes
    // an event while /recent is in flight, that live update is newer than the
    // response snapshot and must win. Events that are still unchanged can be
    // safely filled in or refreshed to close the startup gap.
    const before = new Map(
      this.events.map((event) => [event.id, JSON.stringify(event)]),
    );
    try {
      const recent = await getJson('./recent?n=200');
      for (const event of [...recent.events].reverse()) {
        const current = this.events.find((candidate) => candidate.id === event.id);
        if (current && JSON.stringify(current) !== before.get(event.id)) continue;
        this.#upsert('event', event);
      }
    } catch (error) {
      console.warn('Could not refresh recent events', error);
    }
  }

  async #refreshHealth() {
    try {
      this.#health = await getJson('./health');
      for (const listener of this.#healthListeners) listener(this.#health);
    } catch (error) {
      console.warn('Could not refresh service health', error);
    }
  }

  #setConnection(connection) {
    if (connection === this.connection) return;
    this.connection = connection;
    for (const listener of this.#connectionListeners) listener(connection);
  }
}
