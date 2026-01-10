import os
import json
from confluent_kafka import Producer
from datetime import datetime

class DBEventProducer:
    def __init__(self):
        print("🔄 Initializing Kafka producer...")
        self.producer = Producer({
            'bootstrap.servers': os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'kafka:9092')
        })
        print("✅ Producer ready!")
    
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
            key=str(record_id).encode('utf-8') if record_id else None,
            value=msg_value
        )
        
        self.producer.poll(0)
        self.producer.flush(timeout=5.0)
        print("✅ Message delivered!")
    
    def close(self):
        self.producer.flush(timeout=10.0)
