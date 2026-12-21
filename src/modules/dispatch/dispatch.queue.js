const { Queue } = require('bullmq');
const { createRedisClient } = require('../../config/redis');

const DISPATCH_QUEUE_NAME = 'order-dispatch';

let queueConnection = null;
let dispatchQueue = null;

function getDispatchQueue() {
  if (!dispatchQueue) {
    queueConnection = createRedisClient();
    dispatchQueue = new Queue(DISPATCH_QUEUE_NAME, {
      connection: queueConnection,
      defaultJobOptions: {
        attempts: 5,
        backoff: {
          type: 'exponential',
          delay: 500,
        },
        removeOnComplete: 500,
        removeOnFail: 500,
      },
    });
  }
  return dispatchQueue;
}

async function closeDispatchQueue() {
  if (dispatchQueue) {
    await dispatchQueue.close();
    dispatchQueue = null;
  }
  if (queueConnection) {
    await queueConnection.quit();
    queueConnection = null;
  }
}

module.exports = {
  DISPATCH_QUEUE_NAME,
  getDispatchQueue,
  closeDispatchQueue,
};
