from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
import threading
import uuid
from producers.event_producer import StreamSocialEventProducer
from consumers.event_consumer import StreamSocialEventConsumer
from src.events.models import EventType

app = FastAPI(title = "StreamSocial Event API")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["http://localhost:5173", "http://localhost:3000", "http://127.0.0.1:5173"],
    allow_credentials=True,
    allow_methods=["GET", "POST", "PUT", "DELETE"],
    allow_headers=["*"],
)

producer = StreamSocialEventProducer()
consumer = StreamSocialEventConsumer()

# Start consumer in background thread
def start_background_consumer():
    consumer.start_consuming()

consumer_thread = threading.Thread(target=start_background_consumer, daemon=True)
consumer_thread.start()

class UserRegistration(BaseModel):
    username: str
    email: str
    source: str = "web"

@app.post("/api/events/user/register")
async def register_user(registration: UserRegistration):
    user_id = str(uuid.uuid4())
    event_id = producer.publish_event(
        EventType.USER_REGISTERED,
        user_id,
        {"username": registration.username, "email": registration.email}
    )
    return {"success": True, "user_id": user_id, "event_id": event_id}

@app.get("/api/events/recent")
async def get_recent_events():
    events = consumer.processed_events[-20:]
    return {"success": True, "events": events, "count": len(events)}