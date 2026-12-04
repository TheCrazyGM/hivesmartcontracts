const unloadPluginProcess = async (plg, sendFn, logger, timeoutMs = 6000) => {
  if (!plg || !plg.cp) {
    return null;
  }

  const { cp, name } = plg;
  if (!cp.connected || cp.exitCode !== null || cp.killed) {
    logger.info(`[${name}] already disconnected or stopped, skipping stop request`);
    return null;
  }

  logger.info(`unloading plugin ${name}`);

  let timeoutHandle = null;
  let onClose = null;

  try {
    const timeoutPromise = new Promise((resolve) => {
      timeoutHandle = setTimeout(() => {
        logger.error(`[${name}] stop request timed out`);
        resolve(null);
      }, timeoutMs);
    });

    const closePromise = new Promise((resolve) => {
      onClose = () => resolve(null);
      cp.once('disconnect', onClose);
      cp.once('exit', onClose);
    });

    let sendPromise;
    try {
      sendPromise = Promise.resolve(sendFn(plg, { action: 'stop' })).catch((error) => {
        logger.error(`[${name}] stop request failed: ${error.message || error}`);
        return null;
      });
    } catch (error) {
      logger.error(`[${name}] stop request failed: ${error.message || error}`);
      sendPromise = Promise.resolve(null);
    }

    return await Promise.race([sendPromise, closePromise, timeoutPromise]);
  } finally {
    if (timeoutHandle) clearTimeout(timeoutHandle);
    if (onClose) {
      cp.removeListener('disconnect', onClose);
      cp.removeListener('exit', onClose);
    }
    if (!cp.killed && cp.exitCode === null) {
      cp.kill('SIGINT');
    }
  }
};

module.exports = {
  unloadPluginProcess,
};
