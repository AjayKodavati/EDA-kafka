from datetime import datetime, timezone
from src.events.models import BaseEvent, EventType
import uuid
import json
from typing import Dict, Any
from confluent_kafka import Producer

class StreamSocialEventProducer:
    def __init__(self, bootstrap_servers = ["localhost:9092"]):
        self.producer = Producer({
            'bootstrap.servers': ','.join(bootstrap_servers)
        })

        self.topic = "streamsocial-events"
    
    def publish_event(self, event_type: EventType, user_id: str, data: Dict[str, Any], metadata: Dict[str, Any] = None):
        if metadata is None:
            metadata = {}

        event = BaseEvent(
            event_id = str(uuid.uuid4()),
            timestamp = datetime.now(timezone.utc),
            event_type = event_type,
            user_id = user_id,
            data = data,
            metadata = metadata
        )

        # Using Pydantic's model_dump_json which handles datetime serialization
        event_json = event.model_dump_json()
        self.producer.produce(
            self.topic, 
            key = user_id.encode('utf-8') if user_id else None, 
            value = event_json.encode('utf-8')
        )
        self.producer.flush()
        print(f"Event published: {event.event_id} of type {event_type}")
        return event.event_id