import json
from confluent_kafka import Consumer, KafkaError
from datetime import datetime
from typing import Callable, Dict

class StreamSocialEventConsumer:
    def __init__(self, topic: str = "streamsocial-events", bootstrap_servers: list = ["localhost:9092"]):
        self.consumer = Consumer({
            'bootstrap.servers': ','.join(bootstrap_servers),
            'group.id': 'streamsocial-consumers',
            'auto.offset.reset': 'latest',
            'enable.auto.commit': True
        })
        self.consumer.subscribe([topic])
        self.event_handlers: Dict[str, Callable] = {}
        self.processed_events = []

    def register_event_handler(self, event_type:str, handler: Callable):
        self.event_handlers[event_type] = handler
        print(f"Handler registered for event type: {event_type}")

    def start_consuming(self):
        try:
            while True:
                msg = self.consumer.poll(timeout=1.0)
                if msg is None:
                    continue
                if msg.error():
                    if msg.error().code() == KafkaError._PARTITION_EOF:
                        continue
                    else:
                        print(f"Consumer error: {msg.error()}")
                        break
                
                # Deserialize message
                event_data = json.loads(msg.value().decode('utf-8'))
                event_type = event_data.get('event_type')
                
                # Store for dashboard
                self.processed_events.append({
                    **event_data,
                    'processed_at': datetime.now().isoformat()
                })
                
                # Process with handler
                if event_type in self.event_handlers:
                    self.event_handlers[event_type](event_data)
                    
                print(f"Processed event: {event_type} for user: {event_data.get('user_id')}")
                    
        except KeyboardInterrupt:
            print("Consumer interrupted")
        except Exception as e:
            print(f"Consumer error: {e}")
        finally:
            self.consumer.close()