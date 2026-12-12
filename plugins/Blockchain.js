const log = require('loglevel');
const { Block } = require('../libs/Block');
const { Transaction } = require('../libs/Transaction');
const { IPC } = require('../libs/IPC');
const { Database } = require('../libs/Database');
const { Bootstrap } = require('../contracts/bootstrap/Bootstrap');
const { HashVerifier } = require('../libs/util/hashVerifier');
const { version: localVersion } = require('../package.json');

const PLUGIN_PATH = require.resolve(__filename);
const { PLUGIN_NAME, PLUGIN_ACTIONS } = require('./Blockchain.constants');

const actions = {};

const ipc = new IPC(PLUGIN_NAME);
let database = null;
let javascriptVMTimeout = 0;
let producing = false;
let stopRequested = false;
let hashVerifier = null;
let enablePerUserTxLimit = true;
let blockProcessingLock = false;

const createGenesisBlock = async (payload) => {
  // check if genesis block hasn't been generated already
  let genesisBlock = await database.getBlockInfo(0);

  if (!genesisBlock) {
    // insert the genesis block
    const { chainId, genesisHiveBlock } = payload;
    const genesisTransactions = await Bootstrap.getBootstrapTransactions(genesisHiveBlock);
    genesisTransactions.unshift(new Transaction(genesisHiveBlock, 0, 'null', 'null', 'null', JSON.stringify({ chainId, genesisHiveBlock })));

    genesisBlock = new Block('2018-06-01T00:00:00', 0, '', '', genesisTransactions, -1, '0');

    log.info(`Start session for genesis block`);
    const session = database.startSession();
    try {
      await session.withTransaction(async (liveSession) => {
        try {
          await genesisBlock.produceBlock(database, javascriptVMTimeout);

          await database.insertGenesisBlock(genesisBlock);
        } catch (e) {
          // Log and rethrow as generic Error to prevent any transactional retry
          log.warn(e);
          throw new Error("Error while procesing block");
        }
      });
    } catch (e) {
      log.warn(e);
      throw e;
    } finally {
      log.info(`End session for genesis block`);
      await database.endSession();
    }
  }
};

function getLatestBlockMetadata() {
  return database.getLatestBlockMetadata();
}

function addBlock(block) {
  return database.addBlock(block);
}

function getRefBlockNumber(block) {
  if (block.otherHashChangeRefHiveBlocks) {
    return block.otherHashChangeRefHiveBlocks[block.otherHashChangeRefHiveBlocks.length - 1];
  }
  return block.refHiveBlockNumber;
}

const isApiMismatchError = (error) => {
  if (!error) return false;
  const message = String(error.message || error);
  return message.includes('tx hash mismatch with api')
    || message.includes('Block mismatch with api');
};

// produce all the pending transactions, that will result in the creation of a block
async function producePendingTransactions(
  refHiveBlockNumber,
  refHiveBlockId,
  prevRefHiveBlockId,
  transactions,
  timestamp,
  options = {},
) {
  const { preloadedVerification = null, isMismatchRetry = false } = options;
  const previousBlock = await getLatestBlockMetadata();
  if (previousBlock) {
    // skip block if it has been parsed already
    const lastRefBlockNumber = getRefBlockNumber(previousBlock);
    if (refHiveBlockNumber <= lastRefBlockNumber) {
      // eslint-disable-next-line no-console
      console.warn(`skipping Hive block ${refHiveBlockNumber} as it has already been parsed`);
      return;
    }

    const newBlock = new Block(
      timestamp,
      refHiveBlockNumber,
      refHiveBlockId,
      prevRefHiveBlockId,
      transactions,
      previousBlock.blockNumber,
      previousBlock.hash,
      previousBlock.databaseHash,
      enablePerUserTxLimit
    );
    log.info(`Start session for block ${newBlock.blockNumber}`);
    const session = database.startSession();

    let verificationResult = preloadedVerification;
    if (!verificationResult && hashVerifier && hashVerifier.isEnabled()) {
      verificationResult = await hashVerifier.getBlockWithMeta(newBlock.blockNumber);
    }
    const mainBlock = verificationResult ? verificationResult.block : null;
    const verifiedByNode = verificationResult ? verificationResult.node : null;
    let apiMismatchError = null;
    let sessionEnded = false;
    try {
      await session.withTransaction(async (liveSession) => {
        log.info(`WithTransaction invoked for block ${newBlock.blockNumber}`);
        try {
          await newBlock.produceBlock(database, javascriptVMTimeout, mainBlock);
          log.info(`ProduceBlock finished for block ${newBlock.blockNumber}`);

          if (newBlock.transactions.length > 0 || newBlock.virtualTransactions.length > 0) {
            if (mainBlock && newBlock.hash) {
              const nodeSuffix = verifiedByNode ? `, Node: ${verifiedByNode}` : '';
              console.log(`Sidechain Block ${mainBlock.blockNumber}${nodeSuffix}, Main db hash: ${mainBlock.databaseHash}, Main block hash: ${mainBlock.hash}, This db hash: ${newBlock.databaseHash}, This block hash: ${newBlock.hash}`); // eslint-disable-line no-console

              if (mainBlock.databaseHash !== newBlock.databaseHash
                  || mainBlock.hash !== newBlock.hash) {
                throw new Error(`Block mismatch with api${verifiedByNode ? ` (${verifiedByNode})` : ''} \nMain: ${JSON.stringify(mainBlock, null, 2)}, \nThis: ${JSON.stringify(newBlock, null, 2)}`);
              }
            }

            await addBlock(newBlock);
          } else if (mainBlock?.refHiveBlockNumber === newBlock.refHiveBlockNumber) {
            throw new Error(`Block mismatch with api${verifiedByNode ? ` (${verifiedByNode})` : ''} \nMain: ${JSON.stringify(mainBlock, null, 2)}, \nThis: ${JSON.stringify(newBlock, null, 2)}`);
          }
        } catch (e) {
          if (isApiMismatchError(e)) {
            apiMismatchError = e;
          }
          // Log and rethrow as generic Error to prevent any transactional retry
          log.warn(e);
          throw new Error("Error while procesing block");
        }
        log.info(`Transaction Callback finished for block ${newBlock.blockNumber}`);
      });
    } catch (e) {
      log.warn(e);
      if (!isMismatchRetry && apiMismatchError && verifiedByNode && hashVerifier) {
        await database.endSession();
        sessionEnded = true;
        const crossCheck = await hashVerifier.crossCheckMismatch(
          newBlock.blockNumber,
          verifiedByNode,
          mainBlock,
        );
        if (crossCheck.confirmedSuspect && crossCheck.altResult) {
          await producePendingTransactions(
            refHiveBlockNumber,
            refHiveBlockId,
            prevRefHiveBlockId,
            transactions,
            timestamp,
            { preloadedVerification: crossCheck.altResult, isMismatchRetry: true },
          );
          return;
        }
      }
      throw e;
    } finally {
      log.info(`End session for block ${newBlock.blockNumber}`);
      if (!sessionEnded) {
        await database.endSession();
      }
    }
  } else {
    throw new Error('block not found');
  }
}

const produceNewBlockSync = async (block, callback = null) => {
  if (stopRequested) return;

  // Wait if another block is being processed
  while (blockProcessingLock) {
    await new Promise(resolve => setTimeout(resolve, 10));
  }

  blockProcessingLock = true;
  producing = true;

  try {
    // the stream parsed transactions from the Hive blockchain
    const {
      refHiveBlockNumber, refHiveBlockId, prevRefHiveBlockId,
      transactions, timestamp, virtualTransactions, replay,
    } = block;
    const newTransactions = [];

    transactions.forEach((transaction) => {
      const finalTransaction = transaction;

      newTransactions.push(new Transaction(
        finalTransaction.refHiveBlockNumber,
        finalTransaction.transactionId,
        finalTransaction.sender,
        finalTransaction.contract,
        finalTransaction.action,
        finalTransaction.payload,
      ));
    });

    // if there are transactions pending we produce a block
    if (newTransactions.length > 0
       || (virtualTransactions && virtualTransactions.length > 0) || replay) {
      await producePendingTransactions(
        refHiveBlockNumber, refHiveBlockId, prevRefHiveBlockId, newTransactions, timestamp,
      );
    }
  } finally {
    producing = false;
    blockProcessingLock = false;
    if (callback) callback();
  }
};

// when stopping, we wait until the current block is produced
function stop(callback) {
  stopRequested = true;
  if (producing) {
    setTimeout(() => stop(callback), 500);
  } else {
    stopRequested = false;
    if (hashVerifier) hashVerifier.stop();
    if (database) database.close();
    callback();
  }
}

const init = async (conf, callback) => {
  const {
    databaseURL,
    databaseName,
  } = conf;
  javascriptVMTimeout = conf.javascriptVMTimeout; // eslint-disable-line prefer-destructuring
  enablePerUserTxLimit = conf.enablePerUserTxLimit; // eslint-disable-line prefer-destructuring
  log.setDefaultLevel(conf.defaultLogLevel ? conf.defaultLogLevel : 'warn');

  hashVerifier = new HashVerifier({
    hashVerificationNode: conf.hashVerificationNode,
    hashVerificationConfig: conf.hashVerificationConfig,
    localVersion,
    selfDomain: conf.domain,
    logger: {
      // eslint-disable-next-line no-console
      info: (...args) => console.log(...args),
      warn: (...args) => log.warn(...args),
      // eslint-disable-next-line no-console
      error: (...args) => console.error(...args),
    },
  });
  await hashVerifier.init();

  database = new Database();
  await database.init(databaseURL, databaseName);

  await createGenesisBlock(conf);

  callback(null);
};

ipc.onReceiveMessage(async (message) => {
  const {
    action,
    payload,
    // from,
  } = message;

  if (action === 'init') {
    init(payload, (res) => {
      console.log('successfully initialized'); // eslint-disable-line no-console
      ipc.reply(message, res);
    });
  } else if (action === 'stop') {
    stop(() => {
      console.log('successfully stopped'); // eslint-disable-line no-console
      ipc.reply(message);
    });
  } else if (action === PLUGIN_ACTIONS.PRODUCE_NEW_BLOCK_SYNC) {
    await produceNewBlockSync(payload);
    ipc.reply(message);
  } else if (action && typeof actions[action] === 'function') {
    ipc.reply(message, actions[action](payload));
  } else {
    ipc.reply(message);
  }
});

module.exports.producePendingTransactions = producePendingTransactions;
module.exports.PLUGIN_NAME = PLUGIN_NAME;
module.exports.PLUGIN_PATH = PLUGIN_PATH;
module.exports.PLUGIN_ACTIONS = PLUGIN_ACTIONS;
