/* eslint-env mocha */
const assert = require('assert').strict;
const {
  HashVerifier,
  normalizeBlockchainUrl,
  extractHostname,
  filterBeaconNodes,
} = require('../libs/util/hashVerifier');

const silentLogger = {
  info() {},
  warn() {},
  error() {},
};

describe('HashVerifier', () => {
  it('normalizes blockchain RPC URLs cleanly', () => {
    assert.equal(normalizeBlockchainUrl('https://he.c0ff33a.uk'), 'https://he.c0ff33a.uk/blockchain');
    assert.equal(normalizeBlockchainUrl('https://he.c0ff33a.uk/'), 'https://he.c0ff33a.uk/blockchain');
    assert.equal(normalizeBlockchainUrl('https://api2.hive-engine.com/rpc/'), 'https://api2.hive-engine.com/rpc/blockchain');
    assert.equal(normalizeBlockchainUrl('https://he.c0ff33a.uk/blockchain'), 'https://he.c0ff33a.uk/blockchain');
    assert.equal(normalizeBlockchainUrl('  https://he.c0ff33a.uk/blockchain/  '), 'https://he.c0ff33a.uk/blockchain');
    assert.equal(normalizeBlockchainUrl(''), null);
    assert.equal(normalizeBlockchainUrl(null), null);
  });

  it('filters PeakD Beacon nodes by score, get_block_info feature, and version', () => {
    const sample = [
      {
        endpoint: 'https://enginerpc.com',
        version: 'ivm-1.1.4',
        score: 100,
        features: ['get_block_info'],
      },
      {
        endpoint: 'https://he.c0ff33a.uk',
        version: 'ivm-1.1.7',
        score: 78,
        features: ['get_status', 'get_block_info'],
      },
      {
        endpoint: 'https://v6-he.atexoras.com:2083',
        version: 'ivm-1.1.7',
        score: 90,
        features: ['get_block_info'],
      },
      {
        endpoint: 'https://api2.hive-engine.com/rpc/',
        version: 'ivm-1.1.7',
        score: 63,
        features: ['get_status'],
      },
      {
        endpoint: 'https://low-score.example',
        version: 'ivm-1.1.7',
        score: 50,
        features: ['get_block_info'],
      },
    ];

    const filtered = filterBeaconNodes(sample, {
      minScore: 70,
      matchVersion: true,
      localVersion: 'ivm-1.1.7',
    });

    assert.deepEqual(filtered, [
      'https://v6-he.atexoras.com:2083/blockchain',
      'https://he.c0ff33a.uk/blockchain',
    ]);
  });

  it('round-robins across nodes and fails over immediately on error with cooldown', async () => {
    const calls = [];
    let currentTime = 1000;
    const sleepCalls = [];

    const httpClient = async (req) => {
      calls.push({ url: req.url, blockNumber: req.data.params.blockNumber });
      if (req.url === 'https://node1.example/blockchain') {
        throw new Error('timeout of 10000ms exceeded');
      }
      return {
        data: {
          result: { blockNumber: req.data.params.blockNumber, hash: `h-${req.data.params.blockNumber}` },
        },
      };
    };

    const verifier = new HashVerifier({
      hashVerificationConfig: {
        nodes: ['https://node1.example', 'https://node2.example', 'https://node3.example'],
        nodeCooldownMs: 30000,
        retryDelayMs: 3000,
      },
      httpClient,
      logger: silentLogger,
      now: () => currentTime,
      sleep: async (ms) => { sleepCalls.push(ms); },
    });

    const b1 = await verifier.getBlock(100);
    const b2 = await verifier.getBlock(101);
    const b3 = await verifier.getBlock(102);

    assert.equal(b1.blockNumber, 100);
    assert.equal(b2.blockNumber, 101);
    assert.equal(b3.blockNumber, 102);
    // node1 failed on block 100 and cooled down, so node2 & node3 served 100..102 with 0 sleeps.
    assert.deepEqual(sleepCalls, []);
    assert.deepEqual(calls, [
      { url: 'https://node1.example/blockchain', blockNumber: 100 },
      { url: 'https://node2.example/blockchain', blockNumber: 100 },
      { url: 'https://node3.example/blockchain', blockNumber: 101 },
      { url: 'https://node2.example/blockchain', blockNumber: 102 },
    ]);

    // After cooldown expires, node1 is tried again.
    currentTime += 31000;
    const b4 = await verifier.getBlock(103);
    assert.equal(b4.blockNumber, 103);
    assert.equal(calls[calls.length - 1].url, 'https://node3.example/blockchain');
  });

  it('falls back to static node when Beacon discovery fails', async () => {
    const httpClient = async (req) => {
      if (req.method === 'GET') {
        throw new Error('ECONNRESET');
      }
      return { data: { result: { blockNumber: req.data.params.blockNumber } } };
    };

    const verifier = new HashVerifier({
      hashVerificationNode: 'https://he.c0ff33a.uk/blockchain',
      hashVerificationConfig: {
        beaconUrl: 'https://beacon.peakd.com/api/he/nodes',
      },
      localVersion: 'ivm-1.1.7',
      httpClient,
      logger: silentLogger,
    });

    await verifier.init();
    assert.deepEqual(verifier.getNodes(), ['https://he.c0ff33a.uk/blockchain']);
    const block = await verifier.getBlock(500);
    assert.equal(block.blockNumber, 500);
    verifier.stop();
  });

  it('prefetches upcoming blocks concurrently without duplicate fetches and pauses cleanly at live head', async () => {
    const fetchedBlocks = [];
    let headBlock = 203;
    let inFlight = 0;
    let maxInFlight = 0;

    const httpClient = async (req) => {
      const { blockNumber } = req.data.params;
      fetchedBlocks.push(blockNumber);
      inFlight += 1;
      maxInFlight = Math.max(maxInFlight, inFlight);
      await new Promise((resolve) => {
        setTimeout(resolve, 10);
      });
      inFlight -= 1;

      if (blockNumber > headBlock) {
        return { data: { result: null } };
      }
      return { data: { result: { blockNumber, hash: `hash-${blockNumber}` } } };
    };

    const verifier = new HashVerifier({
      hashVerificationConfig: {
        nodes: ['https://n1.example', 'https://n2.example'],
        prefetchWindow: 4,
        prefetchConcurrency: 2,
        maxRetries: 1,
        retryDelayMs: 0,
      },
      httpClient,
      logger: silentLogger,
    });

    const b200 = await verifier.getBlockWithMeta(200);
    const b201 = await verifier.getBlockWithMeta(201);
    const b202 = await verifier.getBlockWithMeta(202);
    const b203 = await verifier.getBlockWithMeta(203);
    assert.equal(b200.block.blockNumber, 200);
    assert.ok(b200.node.startsWith('https://n'));
    assert.equal(b201.block.blockNumber, 201);
    assert.ok(b201.node.startsWith('https://n'));
    assert.equal(b202.block.blockNumber, 202);
    assert.equal(b203.block.blockNumber, 203);
    // 1 cold foreground fetch + at most prefetchConcurrency (2) background prefetches.
    assert.ok(maxInFlight <= 3, `expected maxInFlight <= 3, got ${maxInFlight}`);
    const fetched200to203 = fetchedBlocks.filter((b) => b >= 200 && b <= 203);
    assert.equal(fetched200to203.length, 4, `expected no duplicate fetches, got ${fetched200to203}`);

    // Block 204 is not on remote yet -> returns null and pauses prefetch.
    const b204Missing = await verifier.getBlock(204);
    assert.equal(b204Missing, null);

    // Once remote catches up, requesting 204 again succeeds and resumes cleanly.
    headBlock = 205;
    const b204Ready = await verifier.getBlock(204);
    assert.equal(b204Ready.blockNumber, 204);
    verifier.stop();
  });

  it('excludes selfDomain and explicit excludeNodes from both Beacon and static pools', async () => {
    assert.equal(extractHostname('he.c0ff33a.uk'), 'he.c0ff33a.uk');
    assert.equal(extractHostname('https://v6-he.atexoras.com:2083/blockchain'), 'v6-he.atexoras.com');

    const httpClient = async (req) => {
      if (req.method === 'GET') {
        return {
          data: [
            {
              endpoint: 'https://he.c0ff33a.uk',
              version: 'ivm-1.1.7',
              score: 95,
              features: ['get_block_info'],
            },
            {
              endpoint: 'https://v6-he.atexoras.com:2083',
              version: 'ivm-1.1.7',
              score: 85,
              features: ['get_block_info'],
            },
            {
              endpoint: 'https://api2.hive-engine.com/rpc/',
              version: 'ivm-1.1.7',
              score: 80,
              features: ['get_block_info'],
            },
          ],
        };
      }
      return { data: { result: { blockNumber: req.data.params.blockNumber } } };
    };

    const verifier = new HashVerifier({
      hashVerificationNode: 'https://he.c0ff33a.uk/blockchain',
      hashVerificationConfig: {
        nodes: ['https://he.c0ff33a.uk/blockchain', 'https://v6-he.atexoras.com:2083'],
        excludeNodes: ['api2.hive-engine.com'],
        beaconUrl: 'https://beacon.peakd.com/api/he/nodes',
      },
      localVersion: 'ivm-1.1.7',
      selfDomain: 'he.c0ff33a.uk',
      httpClient,
      logger: silentLogger,
    });

    await verifier.init();
    assert.deepEqual(verifier.getNodes(), ['https://v6-he.atexoras.com:2083/blockchain']);
    verifier.stop();
  });

  it('quarantines a rogue node when a second peer disagrees on a mismatched block', async () => {
    const currentTime = 10000;
    const calls = [];
    const httpClient = async (req) => {
      const { blockNumber } = req.data.params;
      calls.push({ url: req.url, blockNumber });
      if (req.url === 'https://rogue.example/blockchain') {
        return {
          data: {
            result: { blockNumber, hash: 'bad-hash', databaseHash: 'bad-db' },
          },
        };
      }
      return {
        data: {
          result: { blockNumber, hash: 'good-hash', databaseHash: 'good-db' },
        },
      };
    };

    const verifier = new HashVerifier({
      hashVerificationConfig: {
        nodes: ['https://rogue.example', 'https://healthy.example'],
        rogueNodeCooldownMs: 60000,
        retryDelayMs: 0,
      },
      httpClient,
      logger: silentLogger,
      now: () => currentTime,
    });

    const first = await verifier.getBlockWithMeta(65356361);
    assert.equal(first.node, 'https://rogue.example/blockchain');

    const check = await verifier.crossCheckMismatch(65356361, first.node, first.block);
    assert.equal(check.confirmedSuspect, true);
    assert.equal(check.altResult.node, 'https://healthy.example/blockchain');
    assert.equal(check.altResult.block.hash, 'good-hash');

    // Subsequent fetches skip the quarantined rogue node completely.
    const next1 = await verifier.getBlockWithMeta(65356362);
    const next2 = await verifier.getBlockWithMeta(65356363);
    assert.equal(next1.node, 'https://healthy.example/blockchain');
    assert.equal(next2.node, 'https://healthy.example/blockchain');

    // If two nodes agree on the same hash, crossCheckMismatch does NOT quarantine.
    const agreeVerifier = new HashVerifier({
      hashVerificationConfig: {
        nodes: ['https://good1.example', 'https://good2.example'],
        rogueNodeCooldownMs: 60000,
      },
      httpClient: async (req) => ({
        data: {
          result: {
            blockNumber: req.data.params.blockNumber,
            hash: 'consensus-hash',
            databaseHash: 'consensus-db',
          },
        },
      }),
      logger: silentLogger,
    });
    const agreeFirst = await agreeVerifier.getBlockWithMeta(65356361);
    const agreeCheck = await agreeVerifier.crossCheckMismatch(
      65356361,
      agreeFirst.node,
      agreeFirst.block,
    );
    assert.equal(agreeCheck.confirmedSuspect, false);
    verifier.stop();
    agreeVerifier.stop();
  });
});
