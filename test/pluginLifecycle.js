/* eslint-env mocha */
const assert = require('assert').strict;
const { EventEmitter } = require('events');
const { unloadPluginProcess } = require('../libs/util/pluginLifecycle');

const createLogger = () => {
  const entries = { info: [], error: [] };
  return {
    entries,
    info: (msg) => entries.info.push(msg),
    error: (msg) => entries.error.push(msg),
  };
};

describe('Plugin graceful shutdown', () => {
  it('skips sending stop when the child IPC channel is already disconnected', async () => {
    const cp = new EventEmitter();
    cp.connected = false;
    cp.exitCode = 0;
    cp.killed = false;
    cp.kill = () => {
      throw new Error('should not kill an already exited process');
    };

    let sendCalled = false;
    const logger = createLogger();
    const res = await unloadPluginProcess(
      { name: 'Streamer', cp },
      () => {
        sendCalled = true;
        return Promise.resolve({ payload: 123 });
      },
      logger,
      50,
    );

    assert.equal(res, null);
    assert.equal(sendCalled, false);
    assert.equal(logger.entries.error.length, 0);
  });

  it('returns the stop payload and terminates the child on clean reply', async () => {
    const cp = new EventEmitter();
    cp.connected = true;
    cp.exitCode = null;
    cp.killed = false;
    const signals = [];
    cp.kill = (signal) => {
      signals.push(signal);
      cp.killed = true;
    };

    const logger = createLogger();
    const res = await unloadPluginProcess(
      { name: 'Streamer', cp },
      async () => ({ payload: 111453966 }),
      logger,
      50,
    );

    assert.deepEqual(res, { payload: 111453966 });
    assert.deepEqual(signals, ['SIGINT']);
    assert.equal(logger.entries.error.length, 0);
  });

  it('resolves immediately without waiting for timeout if child disconnects mid-stop', async () => {
    const cp = new EventEmitter();
    cp.connected = true;
    cp.exitCode = null;
    cp.killed = false;
    cp.kill = () => {
      cp.killed = true;
    };

    const logger = createLogger();
    const start = Date.now();
    const res = await unloadPluginProcess(
      { name: 'P2P', cp },
      () => new Promise(() => {
        setTimeout(() => {
          cp.connected = false;
          cp.emit('disconnect');
        }, 5);
      }),
      logger,
      2000,
    );

    assert.equal(res, null);
    assert.ok(Date.now() - start < 500);
    assert.equal(logger.entries.error.length, 0);
  });

  it('logs a timeout error and kills the child if it never replies', async () => {
    const cp = new EventEmitter();
    cp.connected = true;
    cp.exitCode = null;
    cp.killed = false;
    const signals = [];
    cp.kill = (signal) => {
      signals.push(signal);
      cp.killed = true;
    };

    const logger = createLogger();
    const res = await unloadPluginProcess(
      { name: 'Blockchain', cp },
      () => new Promise(() => {}),
      logger,
      20,
    );

    assert.equal(res, null);
    assert.deepEqual(signals, ['SIGINT']);
    assert.equal(logger.entries.error.length, 1);
    assert.match(logger.entries.error[0], /stop request timed out/);
  });
});
