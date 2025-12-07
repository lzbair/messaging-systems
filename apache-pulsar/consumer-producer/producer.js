// producer.js
const Pulsar = require('pulsar-client');
const { serviceUrl, topic } = require('./config');

(async () => {
  console.log('🚀 Starting Pulsar producer');
  console.log('Service URL:', serviceUrl);
  console.log('Topic      :', topic);

  const client = new Pulsar.Client({
    serviceUrl,
    operationTimeoutSeconds: 30,
  });

  const producer = await client.createProducer({
    topic,
    // You can tune batching, compression, etc. here if you want
  });

  // Helper to build a transaction event
  const buildEvent = (txId, status, data) => ({
    txId,
    status,
    data,
    ts: Date.now(),
  });

  // We'll send 4 messages, with 2 different txIds
  const events = [
    buildEvent('101', 'CREATED', 'amount=9.99'),
    buildEvent('101', 'AUTHORIZED', 'authCode=ABC123'),
    buildEvent('202', 'CREATED', 'amount=19.99'),
    buildEvent('202', 'FAILED', 'reason=INSUFFICIENT_FUNDS'),
  ];

  console.log('Producing messages...\n');

  for (const evt of events) {
    const json = JSON.stringify(evt);

    // Use txId as partition key → all events for same txId go to same partition
    const msg = {
      data: Buffer.from(json),
      partitionKey: evt.txId,
      properties: {
        txId: evt.txId,
        status: evt.status,
      },
    };

    const msgId = await producer.send(msg);

    console.log('Sent message:');
    console.log('  txId     :', evt.txId);
    console.log('  status   :', evt.status);
    console.log('  msgId    :', msgId.toString());
    console.log('  payload  :', json);
    console.log();
  }

  await producer.flush();
  await producer.close();
  await client.close();

  console.log('✅ Producer finished and closed');
})().catch((err) => {
  console.error('❌ Producer error:', err);
  process.exit(1);
});
