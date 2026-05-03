"""
Notification Service - Banking Microservices
Handles: Email/SMS alerts for high-value transactions, account status changes
Logs all notifications to notification_log DB table
"""
import os, logging, json, time
from datetime import datetime
from typing import Optional
from fastapi import FastAPI, HTTPException, Depends, Request, BackgroundTasks
from pydantic import BaseModel
from sqlalchemy import create_engine, Column, Integer, String, Float, DateTime, Boolean
from sqlalchemy.orm import declarative_base, Session, sessionmaker
from prometheus_client import Counter, Histogram, generate_latest, CONTENT_TYPE_LATEST
from starlette.responses import Response
import uvicorn

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("notification-service")

def log(cid, path, latency, **kw):
    logger.info(json.dumps({"timestamp": datetime.utcnow().isoformat(),
        "service": "notification-service", "correlationId": cid,
        "path": path, "latency_ms": round(latency,2), **kw}))

DATABASE_URL = os.getenv("DATABASE_URL", "sqlite:///./notification.db")
SMTP_HOST    = os.getenv("SMTP_HOST", "smtp.mailtrap.io")
SMTP_PORT    = int(os.getenv("SMTP_PORT", "587"))
SMTP_USER    = os.getenv("SMTP_USER", "")
SMTP_PASS    = os.getenv("SMTP_PASS", "")

engine = create_engine(DATABASE_URL, connect_args={"check_same_thread": False} if "sqlite" in DATABASE_URL else {})
SessionLocal = sessionmaker(bind=engine)
Base = declarative_base()

class NotificationLog(Base):
    __tablename__ = "notifications_log"
    id           = Column(Integer, primary_key=True, autoincrement=True)
    event        = Column(String, nullable=False)
    account_id   = Column(Integer, nullable=False)
    amount       = Column(Float, nullable=True)
    note         = Column(String, nullable=True)
    channel      = Column(String, default="EMAIL")  # EMAIL|SMS|PUSH
    status       = Column(String, default="SENT")   # SENT|FAILED|SIMULATED
    created_at   = Column(DateTime, default=datetime.utcnow)

Base.metadata.create_all(bind=engine)

def get_db():
    db = SessionLocal(); yield db; db.close()

NOTIFICATIONS_SENT   = Counter("notifications_sent_total","Notifications sent",["event","channel"])
REQUEST_COUNT        = Counter("http_requests_total","Requests",["method","path","status"])
REQUEST_DURATION     = Histogram("http_request_duration_seconds","Duration",["path"])

app = FastAPI(title="Notification Service", version="1.0.0")

@app.middleware("http")
async def mw(request: Request, call_next):
    start = time.time()
    resp = await call_next(request)
    lat = (time.time()-start)*1000
    REQUEST_COUNT.labels(request.method, request.url.path, resp.status_code).inc()
    REQUEST_DURATION.labels(request.url.path).observe(lat/1000)
    log(request.headers.get("X-Correlation-ID","none"), str(request.url.path), lat,
        method=request.method, status=resp.status_code)
    return resp

@app.get("/health")
def health(): return {"status": "UP", "service": "notification-service"}

@app.get("/metrics")
def metrics(): return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)

class NotifyRequest(BaseModel):
    event: str
    account_id: int
    amount: Optional[float] = None
    note: Optional[str] = ""

def send_email_simulation(event: str, account_id: int, amount: float, note: str):
    """Simulate email sending — replace with real SMTP in production"""
    logger.info(json.dumps({
        "event": "email_sent",
        "to": f"customer_of_account_{account_id}@bank.com",
        "subject": f"Banking Alert: {event}",
        "body": f"Your account {account_id} has a {event} event. Amount: ₹{amount:,.2f}. Ref: {note}",
        "smtp_host": SMTP_HOST
    }))
    # Real implementation:
    # import smtplib
    # with smtplib.SMTP(SMTP_HOST, SMTP_PORT) as server:
    #     server.login(SMTP_USER, SMTP_PASS)
    #     server.sendmail(FROM, TO, message)

def process_notification(event: str, account_id: int, amount: float, note: str, db: Session):
    status = "SIMULATED"
    try:
        send_email_simulation(event, account_id, amount, note)
        status = "SENT"
    except Exception as e:
        logger.error(json.dumps({"event": "notification_error", "error": str(e)}))
        status = "FAILED"
    finally:
        log_entry = NotificationLog(event=event, account_id=account_id,
                                    amount=amount, note=note, status=status)
        db.add(log_entry); db.commit()
        NOTIFICATIONS_SENT.labels(event, "EMAIL").inc()

# Internal endpoint called by Transaction Service
@app.post("/internal/notify", status_code=202)
def notify(body: NotifyRequest, background_tasks: BackgroundTasks, db: Session = Depends(get_db)):
    background_tasks.add_task(process_notification, body.event, body.account_id,
                              body.amount or 0, body.note or "", db)
    return {"status": "queued", "event": body.event}

# Public endpoints for status updates
@app.post("/notifications/account-status")
def account_status_notification(account_id: int, new_status: str, db: Session = Depends(get_db)):
    process_notification(f"ACCOUNT_STATUS_CHANGED_TO_{new_status}", account_id, 0, "", db)
    return {"status": "sent"}

@app.get("/notifications/logs")
def get_logs(account_id: Optional[int] = None, limit: int = 50, db: Session = Depends(get_db)):
    q = db.query(NotificationLog)
    if account_id: q = q.filter_by(account_id=account_id)
    logs = q.order_by(NotificationLog.created_at.desc()).limit(limit).all()
    return [{"id": l.id, "event": l.event, "account_id": l.account_id,
             "amount": l.amount, "channel": l.channel, "status": l.status,
             "created_at": str(l.created_at)} for l in logs]

if __name__ == "__main__":
    uvicorn.run("main:app", host="0.0.0.0", port=8014)
