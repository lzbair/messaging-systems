# Pulsar cluster up & running
Go to pulsar-cluster

```
docker compose up
```

## Set up broker

### Connect to broker
docker exec -it broker /bin/bash

### Create tenant, namespaces, topics
```
pulsar-admin tenants create lzbair

pulsar-admin namespaces create lzbair/lz-App

pulsar-admin topics \
  create-partitioned-topic \
    lzbair/lz-App/lz-Transactions \
    -p 3
```  



```
pulsar-admin topics list lzbair/lz-App
```

### Configure consumers

Create one logical consumer.  
A consumer subscribes to the logical topic

Topic has 3 partitions → Pulsar internally creates:
> C1 → lz-Transactions-0  
C2 → lz-Transactions-1  
C3 → lz-Transactions-2


```
bin/pulsar-client consume \
  lzbair/lz-App/lz-Transactions \
  -s tx-sub \
  -n 0 \
  -p Earliest

## -s tx-sub = subscription name.
## -n 0 = consume indefinitely.
## -p Earliest = "Position". It tells Pulsar where to start reading messages when the subscription starts..

```

### Produce messages

```
cat << 'EOF' > /tmp/tx.json
{
  "txId": "101",
  "status": "CREATED",
  "data": "txKey=txValue"
}
EOF
```

```
bin/pulsar-client produce \
  lzbair/lz-App/lz-Transactions \
  -f /tmp/tx.json \
  -n 4

# -n : number of messages to send
```


### Stanadalone producer é consumer
Go to 
folder "consumer-producer"  
Do and watch:
> npm install  
npm run consumer  
npm rum producedr


## Notes

### Type of topics

> A partitioned topic is a logical topic split into multiple sub-topics, called partitions, so that messages can be processed in parallel.

| Feature     | Non-partitioned             | Partitioned                    |
| ----------- | --------------------------- | ------------------------------ |
| Throughput  | Low                         | High                           |
| Parallelism | No                          | Yes                            |
| Ordering    | Global                      | Per partition                  |
| Scaling     | Not really                  | Easy                           |
| Use cases   | Small streams, strict order | High volume, sharded workloads |

> If your use case needs strict ordering of all messages in a topic (global FIFO), don’t use partitions.

> If your use case needs strict ordering of all messages in a topic (global FIFO), don’t use partitions.  
> Partitioned topics = multiple physical topics; Pulsar routes messages round-robin or by key for scalability.

> One logical consumer attaches to all partitions, but ordering is guaranteed per partition, not globally.

> Subscription state lives on the broker; unacked messages stay in backlog and are redelivered after restarts.

> Use peek-messages on partition topics to inspect actual backlog messages without consuming them.

> Subscription names define consumption behavior: same name = shared workload; different names = independent streams.