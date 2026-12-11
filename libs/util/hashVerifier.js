const axios = require('axios');

const DEFAULT_BEACON_REFRESH_INTERVAL_MS = 300000;
const DEFAULT_BEACON_MIN_SCORE = 70;
const DEFAULT_PREFETCH_WINDOW = 0;
const DEFAULT_PREFETCH_CONCURRENCY = 4;
const DEFAULT_REQUEST_TIMEOUT_MS = 10000;
const DEFAULT_MAX_RETRIES = 3;
const DEFAULT_RETRY_DELAY_MS = 3000;
const DEFAULT_NODE_COOLDOWN_MS = 30000;

const normalizeBlockchainUrl = (rawUrl) => {
  if (typeof rawUrl !== 'string') return null;
  const trimmed = rawUrl.trim();
  if (!trimmed) return null;
  const withoutTrailingSlash = trimmed.replace(/\/+$/, '');
  if (withoutTrailingSlash.endsWith('/blockchain')) {
    return withoutTrailingSlash;
  }
  return `${withoutTrailingSlash}/blockchain`;
};

const extractHostname = (rawValue) => {
  if (typeof rawValue !== 'string') return null;
  const trimmed = rawValue.trim();
  if (!trimmed) return null;
  try {
    const withScheme = /^https?:\/\//i.test(trimmed) ? trimmed : `https://${trimmed}`;
    return new URL(withScheme).hostname.toLowerCase();
  } catch (error) {
    return null;
  }
};

const buildExcludedHosts = (selfDomain, excludeNodes) => {
  const excluded = new Set();
  const addHost = (val) => {
    const host = extractHostname(val);
    if (host) excluded.add(host);
  };
  addHost(selfDomain);
  if (Array.isArray(excludeNodes)) {
    excludeNodes.forEach(addHost);
  }
  return excluded;
};

const dedupeNormalizedUrls = (urls, excludedHosts = null) => {
  const seen = new Set();
  const result = [];
  urls.forEach((rawUrl) => {
    const normalized = normalizeBlockchainUrl(rawUrl);
    if (!normalized || seen.has(normalized)) return;
    if (excludedHosts && excludedHosts.size > 0) {
      const host = extractHostname(normalized);
      if (host && excludedHosts.has(host)) return;
    }
    seen.add(normalized);
    result.push(normalized);
  });
  return result;
};

const filterBeaconNodes = (beaconNodes, {
  minScore,
  matchVersion,
  localVersion,
  excludedHosts = null,
}) => {
  if (!Array.isArray(beaconNodes)) return [];
  const matching = beaconNodes
    .filter((entry) => {
      if (!entry || typeof entry.endpoint !== 'string') return false;
      if (typeof entry.score !== 'number' || entry.score < minScore) return false;
      if (!Array.isArray(entry.features) || !entry.features.includes('get_block_info')) {
        return false;
      }
      if (matchVersion && localVersion && entry.version !== localVersion) {
        return false;
      }
      if (excludedHosts && excludedHosts.size > 0) {
        const host = extractHostname(entry.endpoint);
        if (host && excludedHosts.has(host)) return false;
      }
      return true;
    })
    .sort((a, b) => b.score - a.score);

  return dedupeNormalizedUrls(matching.map((entry) => entry.endpoint), excludedHosts);
};

const defaultSleep = (ms) => new Promise((resolve) => {
  setTimeout(resolve, ms);
});

class HashVerifier {
  constructor(options = {}) {
    const {
      hashVerificationNode = false,
      hashVerificationConfig = {},
      localVersion = null,
      selfDomain = null,
      httpClient = axios,
      logger = console,
      now = () => Date.now(),
      sleep = defaultSleep,
    } = options;

    const config = hashVerificationConfig && typeof hashVerificationConfig === 'object'
      ? hashVerificationConfig
      : {};

    this.excludedHosts = buildExcludedHosts(selfDomain, config.excludeNodes);

    const initialStatic = [];
    if (Array.isArray(config.nodes)) {
      initialStatic.push(...config.nodes);
    }
    if (Array.isArray(hashVerificationNode)) {
      initialStatic.push(...hashVerificationNode);
    } else if (typeof hashVerificationNode === 'string') {
      initialStatic.push(hashVerificationNode);
    }

    this.staticNodes = dedupeNormalizedUrls(initialStatic, this.excludedHosts);
    this.nodes = [...this.staticNodes];

    this.beaconUrl = typeof config.beaconUrl === 'string' && config.beaconUrl.trim()
      ? config.beaconUrl.trim()
      : null;
    this.beaconRefreshIntervalMs = Number.isInteger(config.beaconRefreshIntervalMs)
      && config.beaconRefreshIntervalMs > 0
      ? config.beaconRefreshIntervalMs
      : DEFAULT_BEACON_REFRESH_INTERVAL_MS;
    this.beaconMinScore = typeof config.beaconMinScore === 'number'
      ? config.beaconMinScore
      : DEFAULT_BEACON_MIN_SCORE;
    this.beaconMatchVersion = config.beaconMatchVersion !== undefined
      ? Boolean(config.beaconMatchVersion)
      : true;
    this.localVersion = localVersion;

    this.prefetchWindow = Number.isInteger(config.prefetchWindow) && config.prefetchWindow > 0
      ? config.prefetchWindow
      : DEFAULT_PREFETCH_WINDOW;
    this.prefetchConcurrency = Number.isInteger(config.prefetchConcurrency)
      && config.prefetchConcurrency > 0
      ? config.prefetchConcurrency
      : DEFAULT_PREFETCH_CONCURRENCY;
    this.requestTimeoutMs = Number.isInteger(config.requestTimeoutMs)
      && config.requestTimeoutMs > 0
      ? config.requestTimeoutMs
      : DEFAULT_REQUEST_TIMEOUT_MS;
    this.maxRetries = Number.isInteger(config.maxRetries) && config.maxRetries > 0
      ? config.maxRetries
      : DEFAULT_MAX_RETRIES;
    this.retryDelayMs = Number.isInteger(config.retryDelayMs) && config.retryDelayMs >= 0
      ? config.retryDelayMs
      : DEFAULT_RETRY_DELAY_MS;
    this.nodeCooldownMs = Number.isInteger(config.nodeCooldownMs) && config.nodeCooldownMs >= 0
      ? config.nodeCooldownMs
      : DEFAULT_NODE_COOLDOWN_MS;

    this.httpClient = httpClient;
    this.logger = logger;
    this.now = now;
    this.sleep = sleep;

    this.cursor = 0;
    this.requestId = 0;
    this.nodeCooldowns = new Map();
    this.prefetchCache = new Map();
    this.prefetchQueue = [];
    this.inFlightPrefetches = 0;
    this.liveHeadPaused = false;
    this.stopped = false;
    this.refreshTimer = null;
  }

  isEnabled() {
    return this.nodes.length > 0 || Boolean(this.beaconUrl);
  }

  getNodes() {
    return [...this.nodes];
  }

  async init() {
    if (!this.beaconUrl) return;
    await this.refreshBeaconNodes();
    if (this.stopped) return;
    this.refreshTimer = setInterval(() => {
      this.refreshBeaconNodes().catch(() => {});
    }, this.beaconRefreshIntervalMs);
    if (typeof this.refreshTimer.unref === 'function') {
      this.refreshTimer.unref();
    }
  }

  clearPendingPrefetchQueue() {
    while (this.prefetchQueue.length > 0) {
      const item = this.prefetchQueue.shift();
      this.prefetchCache.delete(item.blockNumber);
      item.resolve({ block: null, node: null });
    }
  }

  stop() {
    this.stopped = true;
    if (this.refreshTimer) {
      clearInterval(this.refreshTimer);
      this.refreshTimer = null;
    }
    this.clearPendingPrefetchQueue();
    this.prefetchCache.clear();
  }

  async refreshBeaconNodes() {
    if (!this.beaconUrl) return this.getNodes();
    try {
      const response = await this.httpClient({
        url: this.beaconUrl,
        method: 'GET',
        timeout: this.requestTimeoutMs,
      });
      const discovered = filterBeaconNodes(response && response.data, {
        minScore: this.beaconMinScore,
        matchVersion: this.beaconMatchVersion,
        localVersion: this.localVersion,
        excludedHosts: this.excludedHosts,
      });
      if (discovered.length > 0) {
        this.nodes = dedupeNormalizedUrls([...discovered, ...this.staticNodes], this.excludedHosts);
        if (this.cursor >= this.nodes.length) {
          this.cursor = 0;
        }
        if (this.logger && typeof this.logger.info === 'function') {
          this.logger.info(
            `[HashVerifier] Active verification pool (${this.nodes.length} nodes): ${this.nodes.join(', ')}`,
          );
        }
      } else if (this.logger && typeof this.logger.warn === 'function') {
        this.logger.warn(
          `[HashVerifier] Beacon returned 0 matching nodes; keeping ${this.nodes.length} fallback node(s)`,
        );
      }
    } catch (error) {
      if (this.logger && typeof this.logger.warn === 'function') {
        this.logger.warn(
          `[HashVerifier] Beacon discovery failed (${error.message || error}); keeping ${this.nodes.length} fallback node(s)`,
        );
      }
    }
    return this.getNodes();
  }

  pickNode(triedNodes) {
    const count = this.nodes.length;
    if (count === 0) return null;
    const currentTime = this.now();

    // First pass: round-robin for an untried, non-cooled-down node.
    for (let i = 0; i < count; i += 1) {
      const idx = (this.cursor + i) % count;
      const candidate = this.nodes[idx];
      const cooldownUntil = this.nodeCooldowns.get(candidate) || 0;
      if (!triedNodes.has(candidate) && cooldownUntil <= currentTime) {
        this.cursor = (idx + 1) % count;
        return candidate;
      }
    }

    // Second pass: any untried node even if currently cooled down.
    for (let i = 0; i < count; i += 1) {
      const idx = (this.cursor + i) % count;
      const candidate = this.nodes[idx];
      if (!triedNodes.has(candidate)) {
        this.cursor = (idx + 1) % count;
        return candidate;
      }
    }

    // Third pass: all nodes were tried; advance round-robin cursor.
    const idx = this.cursor % count;
    this.cursor = (idx + 1) % count;
    return this.nodes[idx];
  }

  async fetchBlockFromPool(blockNumber) {
    if (this.nodes.length === 0) return { block: null, node: null };

    const triedNodes = new Set();
    for (let attempt = 1; attempt <= this.maxRetries; attempt += 1) {
      if (this.stopped) return { block: null, node: null };

      const node = this.pickNode(triedNodes);
      if (!node) return { block: null, node: null };
      triedNodes.add(node);

      this.requestId += 1;
      try {
        // eslint-disable-next-line no-await-in-loop
        const response = await this.httpClient({
          url: node,
          method: 'POST',
          timeout: this.requestTimeoutMs,
          headers: {
            'content-type': 'application/json',
          },
          data: {
            jsonrpc: '2.0',
            id: this.requestId,
            method: 'getBlockInfo',
            params: { blockNumber },
          },
        });
        const block = response && response.data ? response.data.result : null;
        if (block) {
          this.nodeCooldowns.delete(node);
          return { block, node };
        }
      } catch (error) {
        if (this.nodeCooldownMs > 0) {
          this.nodeCooldowns.set(node, this.now() + this.nodeCooldownMs);
        }
        if (attempt >= this.maxRetries && this.logger && typeof this.logger.error === 'function') {
          this.logger.error(error);
        }
      }

      if (attempt < this.maxRetries) {
        const hasUntriedNode = triedNodes.size < this.nodes.length;
        if (!hasUntriedNode && this.retryDelayMs > 0) {
          await this.sleep(this.retryDelayMs); // eslint-disable-line no-await-in-loop
        }
      }
    }

    return { block: null, node: null };
  }

  evictBefore(blockNumber) {
    Array.from(this.prefetchCache.keys()).forEach((key) => {
      if (key < blockNumber) {
        this.prefetchCache.delete(key);
      }
    });
    if (this.prefetchQueue.length > 0) {
      this.prefetchQueue = this.prefetchQueue.filter((item) => item.blockNumber >= blockNumber);
    }
  }

  schedulePrefetch(startBlock) {
    if (
      this.stopped
      || this.prefetchWindow <= 0
      || this.liveHeadPaused
      || this.nodes.length === 0
    ) {
      return;
    }
    const endBlock = startBlock + this.prefetchWindow - 1;
    for (let b = startBlock; b <= endBlock; b += 1) {
      if (!this.prefetchCache.has(b)) {
        let resolveEntry;
        const promise = new Promise((resolve) => {
          resolveEntry = resolve;
        });
        this.prefetchCache.set(b, promise);
        this.prefetchQueue.push({ blockNumber: b, resolve: resolveEntry });
      }
    }
    this.drainPrefetchQueue();
  }

  drainPrefetchQueue() {
    while (
      !this.stopped
      && !this.liveHeadPaused
      && this.inFlightPrefetches < this.prefetchConcurrency
      && this.prefetchQueue.length > 0
    ) {
      const next = this.prefetchQueue.shift();
      this.inFlightPrefetches += 1;
      this.fetchBlockFromPool(next.blockNumber)
        .then((result) => {
          if (!result || !result.block) {
            this.liveHeadPaused = true;
            this.clearPendingPrefetchQueue();
          }
          next.resolve(result || { block: null, node: null });
        })
        .catch(() => {
          next.resolve({ block: null, node: null });
        })
        .finally(() => {
          this.inFlightPrefetches -= 1;
          this.drainPrefetchQueue();
        });
    }
  }

  async getBlockWithMeta(blockNumber) {
    if (!this.isEnabled()) return { block: null, node: null };

    this.evictBefore(blockNumber);

    let resultPromise;
    if (this.prefetchCache.has(blockNumber)) {
      resultPromise = this.prefetchCache.get(blockNumber);
      this.prefetchCache.delete(blockNumber);
    } else {
      resultPromise = this.fetchBlockFromPool(blockNumber);
    }

    if (this.prefetchWindow > 0 && !this.liveHeadPaused) {
      this.schedulePrefetch(blockNumber + 1);
    }

    const result = (await resultPromise) || { block: null, node: null };
    if (result.block) {
      if (this.liveHeadPaused) {
        this.liveHeadPaused = false;
        if (this.prefetchWindow > 0) {
          this.schedulePrefetch(blockNumber + 1);
        }
      }
    } else {
      this.liveHeadPaused = true;
      this.clearPendingPrefetchQueue();
    }

    return result;
  }

  async getBlock(blockNumber) {
    const result = await this.getBlockWithMeta(blockNumber);
    return result ? result.block : null;
  }
}

module.exports = {
  HashVerifier,
  normalizeBlockchainUrl,
  extractHostname,
  filterBeaconNodes,
};
