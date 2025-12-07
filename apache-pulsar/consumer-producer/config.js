// config.js
require('dotenv').config();

const {
  PULSAR_SERVICE_URL,
  PULSAR_TENANT,
  PULSAR_NAMESPACE,
  PULSAR_TOPIC_NAME,
  PULSAR_SUBSCRIPTION,
} = process.env;

if (!PULSAR_SERVICE_URL) {
  throw new Error('PULSAR_SERVICE_URL is not set');
}

const topic = `persistent://${PULSAR_TENANT}/${PULSAR_NAMESPACE}/${PULSAR_TOPIC_NAME}`;

module.exports = {
  serviceUrl: PULSAR_SERVICE_URL,
  topic,
  subscription: PULSAR_SUBSCRIPTION || 'tx-sub',
};
