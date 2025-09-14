The key component of this project is the web connector. For reference, the connector files and App.tsx are included in the repo.

Flink
FLINK_VERSION=1.16.0
PYTHON_VERSION=3.7.9
FLINK_PROPERTIES="jobmanager.rpc.address:jobmanager
        tastmanager.numberOfTaskSlots:2
        parallelism.default:2"

Confluent Kafka Configuration (Dump)
CONFLUENT_KAFKA_KEY=your-confluent-kafka-key
CONFLUENT_KAFKA_SECRET=your-confluent-kafka-secret
CONFLUENT_BOOTSTRAP_SERVERS=your-confluent-bootstrap-servers
CONFLUENT_OUTPUT_TOPIC=your-output-topic

Confluent Kafka Configuration (Pull)
KAFKA_KEY
KAFKA_URL
KAFKA_TOPIC

PostgreSQL Configuration
POSTGRES_URL
POSTGRES_USER
POSTGRES_PASSWORD

IP Geolocation API
IP_CODING_KEY

docker compose exec jobmanager \
  ./bin/flink run \
    -py /opt/src/job/main.py \
    --pyFiles /opt/src \
    -d