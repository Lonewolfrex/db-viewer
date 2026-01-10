from confluent_kafka import Producer
import json
from datetime import datetime

class DBEventProducer:
    def __init__(self):
        self.producer = Producer({
            'bootstrap.servers': os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'kafka:9092')
        })
        
        # 🔥 ENSURE TOPIC EXISTS
        self.admin_client = AdminClient({
            'bootstrap.servers': os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'kafka:9092')
        })
        self.create_topic_if_not_exists('db-events')
    
    def create_topic_if_not_exists(self, topic_name):
        topic_list = [t.topic_name for t in self.admin_client.list_topics().topics.values()]
        if topic_name not in topic_list:
            futures = self.admin_client.create_topics([NewTopic(topic_name, num_partitions=1, replication_factor=1)])
            for topic, f in futures.items():
                try:
                    f.result()
                    print(f"✅ Created topic: {topic}")
                except Exception as e:
                    print(f"⚠️ Topic {topic} creation failed: {e}")
    
    def send_event(self, table, operation, record_id=None, data=None):
        event = {
            'timestamp': datetime.utcnow().isoformat(),
            'table': table,
            'operation': operation,
            'record_id': record_id,
            'data': data
        }
        msg_value = json.dumps(event).encode('utf-8')
        print(f"📤 PRODUCING to db-events: {table}.{operation}")
        
        self.producer.produce(
            topic='db-events',
            key=str(record_id).encode('utf-8'),
            value=msg_value
        )
        
        # CRITICAL: Force send + wait
        self.producer.poll(0)
        self.producer.flush(timeout=10.0)
        print("✅ Message delivered!")
    
    def close(self):
        self.producer.flush(timeout=10.0)
    
    def send_event(self, table, operation, record_id=None, data=None):
        event = {
            'timestamp': datetime.utcnow().isoformat(),
            'table': table,
            'operation': operation,
            'record_id': record_id,
            'data': data
        }
        print(f"📤 PRODUCING: {table}.{operation}")
        self.producer.produce('db-events', key=None, value=json.dumps(event).encode('utf-8'))
        
        # CRITICAL: Flush to send immediately
        self.producer.flush(timeout=5.0)  # Wait up to 5s
        print("✅ Message flushed!")