
## Components
- All java code is in a single file, org.nfcu.Main
- When run, an embedded instance of Hazelcast will be started, and then two pipelines will be deployed - a producer and a consumer.
- The producer pipeline will write a small batch of items to a Kafka topic and then exit
- The consumer pipeline will read the messages from Kafka and take the indicated action - add an item to the cache, delete an item from the cache, or clear the cache.
- When the consumer finishes it will remain running / ready; management center or other tools could be used to examine cluster state if desired.

### Building everything
   mvn build

### Running everything

- Start Kafka (and zookeeper)
    docker-compose up -d
- Run Main - from ide or terminal
    
    