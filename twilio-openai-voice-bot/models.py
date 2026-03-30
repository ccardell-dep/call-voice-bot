from datetime import datetime
from sqlalchemy import Column, Integer, String, Text, DateTime
from database import Base


class CallLog(Base):
    __tablename__ = "call_logs"

    id = Column(Integer, primary_key=True, index=True)
    phone_number = Column(String(50), nullable=True)
    call_sid = Column(String(100), unique=True, index=True)
    status = Column(String(20), default="initiated")
    duration_seconds = Column(Integer, default=0)
    transcript = Column(Text, default="")
    summary = Column(Text, default="")
    analysis = Column(Text, default="")
    created_at = Column(DateTime, default=datetime.utcnow)


class ScheduledCall(Base):
    __tablename__ = "scheduled_calls"

    id = Column(Integer, primary_key=True, index=True)
    phone_number = Column(String(50), nullable=False)
    contact_name = Column(String(100), nullable=True)       # Nombre del contacto, ej. "Mauricio"
    custom_instructions = Column(Text, nullable=True)       # Prompt adicional exclusivo de esta llamada
    scheduled_for = Column(DateTime, nullable=False)
    status = Column(String(20), default="pending")  # pending | called | failed | cancelled
    call_sid = Column(String(100), nullable=True)
    error_message = Column(Text, nullable=True)
    created_at = Column(DateTime, default=datetime.utcnow)
