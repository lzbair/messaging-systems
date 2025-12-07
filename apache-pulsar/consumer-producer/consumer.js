// consumer.js
const Pulsar = require('pulsar-client');
const { serviceUrl, topic, subscription } = require('./config');

(async () => {
  console.log('📡 Starting Pulsar consumer');
  console.log('Service URL   :', serviceUrl);
  console.log('Topic         :', topic);
  console.log('Subscription  :', subscription);

  const client = new Pulsar.Client({
    serviceUrl,
    operationTimeoutSeconds: 30,
  });

  const consumer = await client.subscribe({
    topic,
    subscription,
    subscriptionType: 'Shared', // or 'Exclusive' if you want only one consumer
    ackTimeoutMs: 10000,
  });

  console.log('\nWaiting for messages...\n');

  // Simple infinite loop (Ctrl + C to stop)
  while (true) {
    try {
      const msg = await consumer.receive();

      const content = msg.getData().toString();
      const topicName = msg.getTopicName(); // includes partition name
      const messageId = msg.getMessageId().toString();
      const properties = msg.getProperties() || {};

      let parsed;
      try {
        parsed = JSON.parse(content);
      } catch {
        parsed = null;
      }

      console.log('----- got message -----');
      console.log('topic      :', topicName); // shows ...-partition-0 / -1 / -2
      console.log('messageId  :', messageId);
      console.log('properties :', properties);
      console.log('raw JSON   :', content);

      if (parsed) {
        console.log('txId       :', parsed.txId);
        console.log('status     :', parsed.status);
        if (parsed.ts) {
          const d = new Date(parsed.ts);
          if (!isNaN(d.getTime())) {
            console.log('ts         :', d.toISOString());
          } else {
            console.log('ts         : (invalid timestamp)', parsed.ts);
          }
        } else {
          console.log('ts           : (no ts field)');
        }
      }
      console.log();

      consumer.acknowledge(msg);
    } catch (err) {
      console.error('❌ Error receiving message:', err);
    }
  }

  // unreachable in this simple demo, but good practice:
  // await consumer.close();
  // await client.close();
})().catch((err) => {
  console.error('❌ Consumer init error:', err);
  process.exit(1);
});
