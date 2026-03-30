import os
import re
import json
import asyncio
import time
from contextlib import asynccontextmanager
from datetime import datetime
from typing import Optional, Dict, Any

# Usar aiohttp en lugar de websockets para mejor compatibilidad
import aiohttp
from dotenv import load_dotenv

from fastapi import FastAPI, WebSocket, Request
from fastapi.responses import HTMLResponse, JSONResponse, Response
from fastapi.websockets import WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware

from twilio.twiml.voice_response import VoiceResponse, Connect
from twilio.rest import Client

from database import init_db, get_session
from models import CallLog, ScheduledCall
from services.ai_analysis import generate_summary, generate_analysis

# =========================
# Load env
# =========================

load_dotenv(dotenv_path=".env", override=True)

OPENAI_API_KEY = os.getenv("OPENAI_API_KEY", "").strip()
OPENAI_REALTIME_MODEL = os.getenv("OPENAI_REALTIME_MODEL", "gpt-4o-realtime-preview-2024-12-17").strip()
VOICE_NAME = os.getenv("VOICE_NAME", "shimmer").strip()

SYSTEM_MESSAGE = os.getenv("SYSTEM_MESSAGE", "").strip()
GREETING_PROMPT = os.getenv("GREETING_PROMPT", "").strip()

PORT = int(os.getenv("PORT", "5050"))
PUBLIC_BASE_URL = os.getenv("PUBLIC_BASE_URL", "").strip().rstrip("/")

TWILIO_ACCOUNT_SID = os.getenv("TWILIO_ACCOUNT_SID", "").strip()
TWILIO_AUTH_TOKEN = os.getenv("TWILIO_AUTH_TOKEN", "").strip()
TWILIO_FROM_NUMBER = os.getenv("TWILIO_FROM_NUMBER", "").strip()

# =========================
# Voces disponibles y configuracion en runtime
# =========================
AVAILABLE_VOICES = ["alloy", "ash", "ballad", "coral", "echo", "sage", "shimmer", "verse"]

_SETTINGS_FILE = "settings.json"


def _load_settings() -> dict:
    try:
        with open(_SETTINGS_FILE) as f:
            return json.load(f)
    except Exception:
        return {}


def _save_settings(data: dict):
    with open(_SETTINGS_FILE, "w") as f:
        json.dump(data, f, indent=2)


# Valores base desde .env, sobreescritos por settings.json si existe
_runtime_settings: dict = {
    "voice": VOICE_NAME if VOICE_NAME in AVAILABLE_VOICES else "shimmer",
    "temperature": 0.8,
    "system_message": SYSTEM_MESSAGE,
    "greeting_prompt": GREETING_PROMPT,
    **_load_settings(),
}

# Imprimir configuración al inicio
print("=" * 60)
print("CONFIGURACIÓN CARGADA:")
print(f"Modelo OpenAI: {OPENAI_REALTIME_MODEL}")
print(f"Voz: {VOICE_NAME}")
print(f"API Key presente: {'Sí' if OPENAI_API_KEY else 'NO'}")
print(f"Public URL: {PUBLIC_BASE_URL}")
print("=" * 60)

# =========================
# Scheduler de llamadas programadas
# =========================
async def scheduler_loop():
    """Revisa cada 30 segundos si hay llamadas programadas listas para ejecutarse."""
    await asyncio.sleep(5)  # Esperar a que el servidor esté listo
    while True:
        try:
            now = datetime.now()
            db = get_session()
            try:
                pending = (
                    db.query(ScheduledCall)
                    .filter(ScheduledCall.status == "pending", ScheduledCall.scheduled_for <= now)
                    .all()
                )
                for sc in pending:
                    try:
                        client = twilio_client()
                        call = client.calls.create(
                            to=sc.phone_number,
                            from_=TWILIO_FROM_NUMBER,
                            url=f"{PUBLIC_BASE_URL}/outbound-call",
                            method="POST",
                            status_callback=f"{PUBLIC_BASE_URL}/call-status",
                            status_callback_method="POST",
                            status_callback_event=["busy", "no-answer", "failed", "completed"],
                        )
                        log = CallLog(phone_number=sc.phone_number, call_sid=call.sid, status="initiated")
                        db.add(log)
                        sc.status = "called"
                        sc.call_sid = call.sid
                        db.commit()
                        print(f"Llamada programada ejecutada: {sc.phone_number} SID={call.sid}")
                    except Exception as e:
                        sc.status = "failed"
                        sc.error_message = str(e)
                        db.commit()
                        import traceback
                        print(f"ERROR llamada programada id={sc.id}: {e}")
                        traceback.print_exc()
            except Exception as e:
                print(f"ERROR scheduler DB: {e}")
                db.rollback()
            finally:
                db.close()
        except Exception as e:
            print(f"ERROR scheduler: {e}")
        await asyncio.sleep(30)


# =========================
# FastAPI
# =========================
@asynccontextmanager
async def lifespan(app):
    init_db()
    print("Base de datos inicializada.")
    task = asyncio.create_task(scheduler_loop())
    print("Scheduler de llamadas programadas activo (revisa cada 30s).")
    yield
    task.cancel()
    try:
        await task
    except asyncio.CancelledError:
        pass


app = FastAPI(lifespan=lifespan)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


def missing_env() -> list:
    req = {
        "OPENAI_API_KEY": OPENAI_API_KEY,
        "PUBLIC_BASE_URL": PUBLIC_BASE_URL,
        "TWILIO_ACCOUNT_SID": TWILIO_ACCOUNT_SID,
        "TWILIO_AUTH_TOKEN": TWILIO_AUTH_TOKEN,
        "TWILIO_FROM_NUMBER": TWILIO_FROM_NUMBER,
    }
    return [k for k, v in req.items() if not v]


def twilio_client() -> Client:
    return Client(TWILIO_ACCOUNT_SID, TWILIO_AUTH_TOKEN)


def build_stream_url() -> str:
    base = PUBLIC_BASE_URL
    if base.startswith("http://"):
        base = base.replace("http://", "ws://", 1)
    elif base.startswith("https://"):
        base = base.replace("https://", "wss://", 1)
    else:
        base = "wss://" + base
    return f"{base}/media-stream"


# =========================
# Dashboard unificado
# =========================
@app.get("/")
def dashboard():
    db = get_session()
    try:
        call_records = db.query(CallLog).order_by(CallLog.created_at.desc()).limit(100).all()
        scheduled_records = (
            db.query(ScheduledCall)
            .filter(ScheduledCall.status.in_(["pending", "failed"]))
            .order_by(ScheduledCall.scheduled_for.desc())
            .limit(50)
            .all()
        )
    finally:
        db.close()

    cur_voice = _runtime_settings["voice"]
    cur_temp = _runtime_settings["temperature"]
    cur_system = _runtime_settings.get("system_message", "").replace('"', '&quot;')
    cur_greeting = _runtime_settings.get("greeting_prompt", "").replace('"', '&quot;')

    voice_options = "\n".join(
        f'<option value="{v}"{" selected" if v == cur_voice else ""}>{v.capitalize()}</option>'
        for v in AVAILABLE_VOICES
    )

    # Filas historial
    history_rows = ""
    for r in call_records:
        date_str = r.created_at.strftime("%d/%m/%Y %H:%M") if r.created_at else "-"
        history_rows += f"""
        <tr onclick="window.location='/call-logs/{r.call_sid}'" style="cursor:pointer;">
          <td>{r.phone_number or "-"}</td>
          <td>{_status_badge(r.status)}</td>
          <td>{_format_duration(r.duration_seconds)}</td>
          <td>{date_str}</td>
          <td><a href="/call-logs/{r.call_sid}" onclick="event.stopPropagation()" style="color:#6366f1;text-decoration:none;">Ver detalle →</a></td>
        </tr>"""
    if not call_records:
        history_rows = '<tr><td colspan="5" style="text-align:center;color:#94a3b8;padding:28px;">Sin llamadas registradas aun</td></tr>'

    # Filas llamadas programadas
    sched_rows = ""
    for s in scheduled_records:
        sched_str = s.scheduled_for.strftime("%d/%m/%Y %H:%M") if s.scheduled_for else "-"
        error_cell = f'<span style="color:#dc2626;font-size:12px;">{s.error_message}</span>' if s.error_message else ""
        cancel_btn = (
            f'<button onclick="cancelScheduled({s.id}, this)" '
            'style="background:#fee2e2;color:#dc2626;border:none;padding:4px 14px;border-radius:6px;cursor:pointer;font-size:13px;font-weight:600;">'
            'Cancelar</button>'
        ) if s.status == "pending" else ""
        name_cell = f'<span style="font-weight:600;">{s.contact_name}</span><br>' if s.contact_name else ""
        sched_rows += f"""
        <tr>
          <td>{name_cell}{s.phone_number}</td>
          <td>{sched_str}</td>
          <td>{_status_badge(s.status)}{error_cell}</td>
          <td>{cancel_btn}</td>
        </tr>"""
    if not scheduled_records:
        sched_rows = '<tr><td colspan="4" style="text-align:center;color:#94a3b8;padding:20px;">Sin llamadas programadas pendientes</td></tr>'

    html = f"""<!DOCTYPE html>
<html>
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>WabiA CRM</title>
  <style>
    * {{ box-sizing: border-box; margin: 0; padding: 0; }}
    body {{ font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Arial, sans-serif; background: #f1f5f9; color: #1e293b; min-height: 100vh; overflow-x: hidden; }}

    /* ===== TOP BAR ===== */
    .topbar {{ position: fixed; top: 0; left: 0; right: 0; z-index: 200; height: 52px; background: #1f2d3d; display: flex; align-items: center; border-bottom: 1px solid #263548; }}
    .tb-back {{ display: flex; align-items: center; gap: 8px; padding: 0 16px; height: 100%; font-size: 13px; font-weight: 600; color: #cbd5e1; background: #263548; border-right: 1px solid #334155; white-space: nowrap; flex-shrink: 0; }}
    .tb-back svg {{ width: 15px; height: 15px; }}
    .tb-brand {{ display: flex; align-items: center; gap: 10px; padding: 0 18px; font-size: 15px; font-weight: 700; color: #fff; border-right: 1px solid #334155; height: 100%; flex-shrink: 0; }}
    .tb-brand .badge {{ font-size: 10px; background: #6366f1; color: #fff; padding: 2px 8px; border-radius: 20px; font-weight: 600; letter-spacing: .3px; }}
    .tb-search {{ flex: 1; display: flex; align-items: center; padding: 0 20px; }}
    .tb-search-wrap {{ position: relative; width: 100%; max-width: 420px; }}
    .tb-search-wrap svg {{ position: absolute; left: 10px; top: 50%; transform: translateY(-50%); color: #64748b; width: 15px; height: 15px; pointer-events: none; }}
    .tb-search input {{ width: 100%; padding: 7px 12px 7px 33px; background: #334155; border: 1px solid #475569; border-radius: 8px; color: #e2e8f0; font-size: 13px; outline: none; }}
    .tb-search input::placeholder {{ color: #64748b; }}
    .tb-search input:focus {{ border-color: #6366f1; }}
    .tb-right {{ display: flex; align-items: center; gap: 2px; padding: 0 14px; flex-shrink: 0; }}
    .tb-btn {{ width: 34px; height: 34px; display: flex; align-items: center; justify-content: center; border-radius: 8px; color: #94a3b8; }}
    .tb-btn svg {{ width: 18px; height: 18px; }}
    .tb-avatar {{ width: 30px; height: 30px; background: #6366f1; border-radius: 50%; display: flex; align-items: center; justify-content: center; font-size: 11px; font-weight: 700; color: #fff; margin-left: 6px; }}

    /* ===== SIDEBAR ===== */
    .sb-menu {{ position: fixed; top: 52px; left: 0; bottom: 0; width: 240px; background: #1a2332; display: flex; flex-direction: column; z-index: 99; overflow-y: auto; }}
    .sb-menu::-webkit-scrollbar {{ width: 4px; }}
    .sb-menu::-webkit-scrollbar-thumb {{ background: #2d3f55; border-radius: 2px; }}
    .sb-lbl {{ padding: 16px 16px 5px; font-size: 10px; font-weight: 700; color: #3d5068; text-transform: uppercase; letter-spacing: 1px; }}
    .sb-item {{ display: flex; align-items: center; gap: 10px; padding: 9px 16px; font-size: 13.5px; font-weight: 500; color: #8fa3b8; position: relative; transition: background .12s; }}
    .sb-item:hover {{ background: rgba(255,255,255,.05); color: #c8d8e8; }}
    .sb-item.active {{ background: rgba(255,255,255,.09); color: #e2eaf4; font-weight: 600; }}
    .sb-item.active::before {{ content: ''; position: absolute; left: 0; top: 0; bottom: 0; width: 3px; background: #6366f1; border-radius: 0 2px 2px 0; }}
    .sb-item svg {{ width: 16px; height: 16px; flex-shrink: 0; opacity: .6; }}
    .sb-item.active svg {{ opacity: .9; }}
    .sb-divider {{ height: 1px; background: rgba(255,255,255,.05); margin: 4px 0; }}
    .sb-channel {{ display: flex; align-items: center; gap: 10px; padding: 9px 16px; font-size: 13.5px; color: #8fa3b8; }}
    .sb-channel:hover {{ background: rgba(255,255,255,.05); color: #c8d8e8; }}
    .sb-dot {{ width: 10px; height: 10px; border-radius: 50%; background: #25d366; flex-shrink: 0; }}
    .sb-flex {{ flex: 1; }}
    .sb-trial {{ margin: 10px 12px 12px; padding: 11px 12px; background: #fff; border-radius: 10px; cursor: default; }}
    .sb-trial-t {{ font-size: 12.5px; font-weight: 700; color: #1e293b; display: flex; align-items: center; gap: 7px; }}
    .sb-trial-s {{ font-size: 11px; color: #64748b; margin-top: 3px; padding-left: 22px; }}
    .sb-bottom {{ border-top: 1px solid rgba(255,255,255,.05); padding: 6px 0; }}
    .sb-footer {{ padding: 10px 16px 14px; }}
    .sb-footer-co {{ font-size: 11px; color: #3d5068; font-weight: 600; }}
    .sb-footer-pl {{ font-size: 10.5px; color: #2d3f55; margin-top: 2px; }}

    /* ===== MAIN ===== */
    .main {{ margin-top: 52px; margin-left: 240px; min-height: calc(100vh - 52px); display: flex; flex-direction: column; }}
    .page-hdr {{ background: #fff; border-bottom: 1px solid #e2e8f0; padding: 0 26px; display: flex; align-items: center; height: 56px; flex-shrink: 0; }}
    .page-title {{ font-size: 16px; font-weight: 700; color: #1e293b; }}
    .page-sub {{ font-size: 12px; color: #94a3b8; margin-left: 12px; font-weight: 400; }}

    /* ===== DASHBOARD CARDS ===== */
    .grid {{ display: grid; grid-template-columns: 1fr 1fr; gap: 18px; padding: 22px 26px; }}
    .grid .full {{ grid-column: 1 / -1; }}
    .card {{ background: #fff; border-radius: 12px; padding: 20px 22px; box-shadow: 0 1px 3px rgba(0,0,0,.06); }}
    .card-title {{ font-size: 12px; font-weight: 700; color: #64748b; text-transform: uppercase; letter-spacing: .5px; margin-bottom: 16px; display: flex; align-items: center; justify-content: space-between; }}
    .card-title a {{ font-size: 12px; color: #6366f1; cursor: pointer; text-transform: none; letter-spacing: 0; font-weight: 600; text-decoration: none; }}
    label {{ display: block; font-size: 13px; font-weight: 600; color: #475569; margin-bottom: 5px; margin-top: 14px; }}
    label:first-child {{ margin-top: 0; }}
    input[type=text], input[type=datetime-local] {{ width: 100%; padding: 9px 12px; border: 1.5px solid #e2e8f0; border-radius: 8px; font-size: 14px; outline: none; color: #1e293b; background: #f8fafc; }}
    input:focus {{ border-color: #6366f1; background: #fff; }}
    .btn {{ width: 100%; margin-top: 14px; background: #6366f1; color: #fff; border: none; padding: 10px; border-radius: 8px; font-size: 14px; font-weight: 700; cursor: pointer; }}
    .btn:hover {{ background: #4f46e5; }}
    .btn:disabled {{ background: #a5b4fc; cursor: not-allowed; }}
    .btn-green {{ background: #16a34a; }}
    .btn-green:hover {{ background: #15803d; }}
    .msg {{ margin-top: 10px; padding: 9px 13px; border-radius: 8px; font-size: 13px; display: none; }}
    .msg.ok {{ background: #f0fdf4; color: #16a34a; border: 1px solid #bbf7d0; }}
    .msg.err {{ background: #fef2f2; color: #dc2626; border: 1px solid #fecaca; }}
    table {{ border-collapse: collapse; width: 100%; }}
    th {{ background: #f8fafc; color: #64748b; padding: 9px 12px; text-align: left; font-size: 11px; font-weight: 700; border-bottom: 1.5px solid #e2e8f0; text-transform: uppercase; letter-spacing: .4px; }}
    td {{ padding: 10px 12px; border-bottom: 1px solid #f1f5f9; font-size: 13px; vertical-align: middle; }}
    tbody tr:last-child td {{ border-bottom: none; }}
    tbody tr:hover td {{ background: #f8fafc; }}
  </style>
</head>
<body>

<!-- TOP BAR -->
<div class="topbar">
  <div class="tb-back">
    <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><path d="M15 19l-7-7 7-7"/></svg>
    Volver al Administrador
  </div>
  <div class="tb-brand">
    <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" style="width:20px;height:20px;color:#6366f1"><path d="M3 5a2 2 0 012-2h3.28a1 1 0 01.948.684l1.498 4.493a1 1 0 01-.502 1.21l-2.257 1.13a11.042 11.042 0 005.516 5.516l1.13-2.257a1 1 0 011.21-.502l4.493 1.498a1 1 0 01.684.949V19a2 2 0 01-2 2h-1C9.716 21 3 14.284 3 6V5z"/></svg>
    WabiA CRM
    <span class="badge">Suplantando</span>
  </div>
  <div class="tb-search">
    <div class="tb-search-wrap">
      <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><circle cx="11" cy="11" r="8"/><path d="M21 21l-4.35-4.35"/></svg>
      <input type="text" placeholder="Buscar conversaciones, plantillas..." />
    </div>
  </div>
  <div class="tb-right">
    <div class="tb-btn">
      <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><path d="M15 17h5l-1.405-1.405A2.032 2.032 0 0118 14.158V11a6.002 6.002 0 00-4-5.659V5a2 2 0 10-4 0v.341C7.67 6.165 6 8.388 6 11v3.159c0 .538-.214 1.055-.595 1.436L4 17h5m6 0v1a3 3 0 11-6 0v-1m6 0H9"/></svg>
    </div>
    <div class="tb-btn">
      <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><circle cx="12" cy="12" r="3"/><path d="M19.4 15a1.65 1.65 0 00.33 1.82l.06.06a2 2 0 010 2.83 2 2 0 01-2.83 0l-.06-.06a1.65 1.65 0 00-1.82-.33 1.65 1.65 0 00-1 1.51V21a2 2 0 01-4 0v-.09A1.65 1.65 0 009 19.4a1.65 1.65 0 00-1.82.33l-.06.06a2 2 0 01-2.83-2.83l.06-.06A1.65 1.65 0 004.68 15a1.65 1.65 0 00-1.51-1H3a2 2 0 010-4h.09A1.65 1.65 0 004.6 9a1.65 1.65 0 00-.33-1.82l-.06-.06a2 2 0 012.83-2.83l.06.06A1.65 1.65 0 009 4.68a1.65 1.65 0 001-1.51V3a2 2 0 014 0v.09a1.65 1.65 0 001 1.51 1.65 1.65 0 001.82-.33l.06-.06a2 2 0 012.83 2.83l-.06.06A1.65 1.65 0 0019.4 9a1.65 1.65 0 001.51 1H21a2 2 0 010 4h-.09a1.65 1.65 0 00-1.51 1z"/></svg>
    </div>
    <div class="tb-avatar">KI</div>
  </div>
</div>

<!-- SIDEBAR MENU -->
<div class="sb-menu">
  <div class="sb-lbl">Principal</div>
  <div class="sb-item">
    <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><path d="M20 13V6a2 2 0 00-2-2H6a2 2 0 00-2 2v7m16 0v5a2 2 0 01-2 2H6a2 2 0 01-2-2v-5m16 0h-2.586a1 1 0 00-.707.293l-2.414 2.414a1 1 0 01-.707.293h-3.172a1 1 0 01-.707-.293l-2.414-2.414A1 1 0 006.586 13H4"/></svg>
    Bandeja de Entrada
  </div>
  <div class="sb-item">
    <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><rect x="3" y="3" width="7" height="7"/><rect x="14" y="3" width="7" height="7"/><rect x="14" y="14" width="7" height="7"/><rect x="3" y="14" width="7" height="7"/></svg>
    Constructor de Flujos
  </div>
  <div class="sb-item">
    <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><path d="M17 20h5v-2a3 3 0 00-5.356-1.857M17 20H7m10 0v-2c0-.656-.126-1.283-.356-1.857M7 20H2v-2a3 3 0 015.356-1.857M7 20v-2c0-.656.126-1.283.356-1.857m0 0a5.002 5.002 0 019.288 0M15 7a3 3 0 11-6 0 3 3 0 016 0z"/></svg>
    Contactos
  </div>
  <div class="sb-item">
    <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><path d="M9 19v-6a2 2 0 00-2-2H5a2 2 0 00-2 2v6a2 2 0 002 2h2a2 2 0 002-2zm0 0V9a2 2 0 012-2h2a2 2 0 012 2v10m-6 0a2 2 0 002 2h2a2 2 0 002-2m0 0V5a2 2 0 012-2h2a2 2 0 012 2v14a2 2 0 01-2 2h-2a2 2 0 01-2-2z"/></svg>
    Pipeline
  </div>
  <div class="sb-item">
    <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><path d="M9 5H7a2 2 0 00-2 2v12a2 2 0 002 2h10a2 2 0 002-2V7a2 2 0 00-2-2h-2M9 5a2 2 0 002 2h2a2 2 0 002-2M9 5a2 2 0 012-2h2a2 2 0 012 2m-6 9l2 2 4-4"/></svg>
    Tasks
  </div>
  <div class="sb-item">
    <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><rect x="3" y="4" width="18" height="18" rx="2" ry="2"/><line x1="16" y1="2" x2="16" y2="6"/><line x1="8" y1="2" x2="8" y2="6"/><line x1="3" y1="10" x2="21" y2="10"/></svg>
    Calendario
  </div>
  <div class="sb-item">
    <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><path d="M11 5.882V19.24a1.76 1.76 0 01-3.417.592l-2.147-6.15M18 13a3 3 0 100-6M5.436 13.683A4.001 4.001 0 017 6h1.832c4.1 0 7.625-1.234 9.168-3v14c-1.543-1.766-5.067-3-9.168-3H7a3.988 3.988 0 01-1.564-.317z"/></svg>
    Campanas
  </div>
  <div class="sb-item">
    <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><path d="M9 12h6m-6 4h6m2 5H7a2 2 0 01-2-2V5a2 2 0 012-2h5.586a1 1 0 01.707.293l5.414 5.414a1 1 0 01.293.707V19a2 2 0 01-2 2z"/></svg>
    Templates
  </div>
  <div class="sb-item">
    <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><polyline points="22 12 18 12 15 21 9 3 6 12 2 12"/></svg>
    Analiticas
  </div>

  <div class="sb-divider"></div>
  <div class="sb-lbl">CANALES</div>
  <div class="sb-channel">
    <div class="sb-dot"></div>
    WhatsApp Business - K...
  </div>

  <div class="sb-divider"></div>
  <div class="sb-lbl">IA</div>
  <div class="sb-item active">
    <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><path d="M3 5a2 2 0 012-2h3.28a1 1 0 01.948.684l1.498 4.493a1 1 0 01-.502 1.21l-2.257 1.13a11.042 11.042 0 005.516 5.516l1.13-2.257a1 1 0 011.21-.502l4.493 1.498a1 1 0 01.684.949V19a2 2 0 01-2 2h-1C9.716 21 3 14.284 3 6V5z"/></svg>
    Asistente de Llamadas
  </div>

  <div class="sb-flex"></div>
  <div class="sb-trial">
    <div class="sb-trial-t">Periodo de prueba</div>
    <div class="sb-trial-s">20 dias restantes</div>
  </div>
  <div class="sb-bottom">
    <div class="sb-item">
      <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><circle cx="12" cy="12" r="3"/><path d="M19.4 15a1.65 1.65 0 00.33 1.82l.06.06a2 2 0 010 2.83 2 2 0 01-2.83 0l-.06-.06a1.65 1.65 0 00-1.82-.33 1.65 1.65 0 00-1 1.51V21a2 2 0 01-4 0v-.09A1.65 1.65 0 009 19.4a1.65 1.65 0 00-1.82.33l-.06.06a2 2 0 01-2.83-2.83l.06-.06A1.65 1.65 0 004.68 15a1.65 1.65 0 00-1.51-1H3a2 2 0 010-4h.09A1.65 1.65 0 004.6 9a1.65 1.65 0 00-.33-1.82l-.06-.06a2 2 0 012.83-2.83l.06.06A1.65 1.65 0 009 4.68a1.65 1.65 0 001-1.51V3a2 2 0 014 0v.09a1.65 1.65 0 001 1.51 1.65 1.65 0 001.82-.33l.06-.06a2 2 0 012.83 2.83l-.06.06A1.65 1.65 0 0019.4 9a1.65 1.65 0 001.51 1H21a2 2 0 010 4h-.09a1.65 1.65 0 00-1.51 1z"/></svg>
      Configuraciones
    </div>
    <div class="sb-item">
      <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><circle cx="12" cy="12" r="10"/><path d="M9.09 9a3 3 0 015.83 1c0 2-3 3-3 3m.08 4h.01"/></svg>
      Ayuda y Soporte
    </div>
    <div class="sb-item">
      <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><rect x="1" y="4" width="22" height="16" rx="2" ry="2"/><line x1="1" y1="10" x2="23" y2="10"/></svg>
      Billing &amp; Subscription
    </div>
  </div>
</div>

<!-- MAIN CONTENT -->
<div class="main">
  <div class="page-hdr">
    <span class="page-title">Asistente de Llamadas</span>
    <span class="page-sub">WabiA Voice AI &middot; Gestion de llamadas salientes</span>
  </div>

  <div class="grid">

    <!-- Llamada inmediata -->
    <div class="card">
      <div class="card-title">Llamar ahora</div>
      <label>Numero de telefono</label>
      <input type="text" id="now-phone" placeholder="+52XXXXXXXXXX" />
      <button class="btn btn-green" id="btn-now" onclick="callNow()">Llamar ahora</button>
      <div class="msg" id="now-msg"></div>
      <p style="font-size:11px;color:#94a3b8;margin-top:10px;">Formato internacional. Cuenta Trial: numero destino debe estar verificado en Twilio.</p>
    </div>

    <!-- Programar llamada -->
    <div class="card">
      <div class="card-title">Programar llamada</div>
      <label>Numero de telefono</label>
      <input type="text" id="sched-phone" placeholder="+52XXXXXXXXXX" />
      <label>Nombre del contacto</label>
      <input type="text" id="sched-name" placeholder="Ej: Mauricio" />
      <label>Fecha y hora</label>
      <input type="datetime-local" id="sched-time" />
      <label>Instrucciones especificas para esta llamada <span style="font-weight:400;color:#94a3b8;">(opcional)</span></label>
      <textarea id="sched-instructions" rows="3" placeholder="Ej: Este cliente ya vio el desarrollo. Enfocate en resolver dudas sobre financiamiento..." style="width:100%;padding:8px 10px;border:1px solid #e2e8f0;border-radius:8px;font-size:14px;resize:vertical;font-family:inherit;"></textarea>
      <button class="btn" id="btn-sched" onclick="scheduleCall()">Programar llamada</button>
      <div class="msg" id="sched-msg"></div>
    </div>

    <!-- Configuracion de voz -->
    <div class="card full">
      <div class="card-title">Configuracion de voz</div>
      <div style="display:flex;gap:32px;align-items:flex-end;flex-wrap:wrap;">
        <div style="flex:1;min-width:200px;">
          <label style="margin-top:0;">Voz del asistente</label>
          <select id="cfg-voice" style="width:100%;padding:9px 12px;border:1.5px solid #e2e8f0;border-radius:8px;font-size:14px;background:#f8fafc;outline:none;">
            {voice_options}
          </select>
        </div>
        <div style="flex:2;min-width:260px;">
          <label style="margin-top:0;">Temperatura: <b id="cfg-temp-val">{cur_temp}</b> <span style="color:#94a3b8;font-weight:400;font-size:12px;">(0.6 = precisa &middot; 1.2 = creativa)</span></label>
          <input type="range" id="cfg-temp" min="0.6" max="1.2" step="0.05" value="{cur_temp}"
            oninput="document.getElementById('cfg-temp-val').textContent=parseFloat(this.value).toFixed(2)"
            style="width:100%;accent-color:#6366f1;cursor:pointer;height:6px;margin-top:10px;" />
        </div>
        <div>
          <button class="btn" id="btn-cfg" onclick="saveSettings()" style="width:auto;padding:10px 24px;margin-top:0;">Guardar</button>
        </div>
      </div>
      <div class="msg" id="cfg-msg" style="margin-top:12px;"></div>
    </div>

    <!-- Editor de prompts -->
    <div class="card full">
      <div class="card-title">Editor de prompts</div>
      <label style="margin-top:0;">Mensaje del sistema (System Message)</label>
      <textarea id="cfg-system" rows="5"
        style="width:100%;padding:9px 12px;border:1.5px solid #e2e8f0;border-radius:8px;font-size:13px;font-family:inherit;background:#f8fafc;outline:none;resize:vertical;color:#1e293b;">{cur_system}</textarea>
      <label>Saludo inicial (Greeting Prompt)</label>
      <textarea id="cfg-greeting" rows="6"
        style="width:100%;padding:9px 12px;border:1.5px solid #e2e8f0;border-radius:8px;font-size:13px;font-family:inherit;background:#f8fafc;outline:none;resize:vertical;color:#1e293b;">{cur_greeting}</textarea>
      <div style="display:flex;gap:12px;align-items:center;margin-top:14px;">
        <button class="btn" id="btn-prompt" onclick="savePrompts()" style="width:auto;padding:10px 24px;margin-top:0;">Guardar prompts</button>
        <span style="font-size:12px;color:#94a3b8;">Los cambios aplican desde la siguiente llamada, sin reiniciar el servidor.</span>
      </div>
      <div class="msg" id="prompt-msg" style="margin-top:12px;"></div>
    </div>

    <!-- Llamadas programadas pendientes -->
    <div class="card full">
      <div class="card-title">
        Llamadas programadas pendientes
        <a onclick="location.reload()">Actualizar</a>
      </div>
      <table>
        <thead><tr><th>Numero</th><th>Fecha programada</th><th>Estado</th><th></th></tr></thead>
        <tbody id="sched-tbody">{sched_rows}</tbody>
      </table>
    </div>

    <!-- Historial -->
    <div class="card full">
      <div class="card-title">
        Historial de llamadas
        <a onclick="location.reload()">Actualizar</a>
      </div>
      <table>
        <thead><tr><th>Numero</th><th>Estado</th><th>Duracion</th><th>Fecha</th><th></th></tr></thead>
        <tbody>{history_rows}</tbody>
      </table>
    </div>

  </div>
</div>

<script>
  (function() {{
    const dt = new Date(Date.now() + 60000);
    dt.setSeconds(0, 0);
    const pad = n => String(n).padStart(2, '0');
    document.getElementById('sched-time').value =
      dt.getFullYear() + '-' + pad(dt.getMonth()+1) + '-' + pad(dt.getDate()) +
      'T' + pad(dt.getHours()) + ':' + pad(dt.getMinutes());
  }})();

  async function callNow() {{
    const phone = document.getElementById('now-phone').value.trim();
    const btn = document.getElementById('btn-now');
    const msg = document.getElementById('now-msg');
    if (!phone) return;
    btn.disabled = true; btn.textContent = 'Iniciando...';
    msg.style.display = 'none';
    try {{
      const res = await fetch('/call', {{
        method: 'POST',
        headers: {{ 'Content-Type': 'application/json' }},
        body: JSON.stringify({{ to: phone }})
      }});
      const data = await res.json();
      msg.style.display = 'block';
      if (data.ok) {{
        msg.className = 'msg ok';
        msg.textContent = 'Llamada iniciada. SID: ' + data.sid;
        setTimeout(() => location.reload(), 3000);
      }} else {{
        msg.className = 'msg err';
        msg.textContent = 'Error: ' + (data.error || JSON.stringify(data));
      }}
    }} catch(e) {{
      msg.style.display = 'block'; msg.className = 'msg err';
      msg.textContent = 'Error de red: ' + e.message;
    }} finally {{
      btn.disabled = false; btn.textContent = 'Llamar ahora';
    }}
  }}

  async function scheduleCall() {{
    const phone = document.getElementById('sched-phone').value.trim();
    const contact_name = document.getElementById('sched-name').value.trim();
    const sched = document.getElementById('sched-time').value;
    const custom_instructions = document.getElementById('sched-instructions').value.trim();
    const btn = document.getElementById('btn-sched');
    const msg = document.getElementById('sched-msg');
    if (!phone || !sched) return;
    btn.disabled = true; btn.textContent = 'Guardando...';
    msg.style.display = 'none';
    try {{
      const res = await fetch('/schedule-call', {{
        method: 'POST',
        headers: {{ 'Content-Type': 'application/json' }},
        body: JSON.stringify({{ phone, contact_name, scheduled_for: sched, custom_instructions }})
      }});
      const data = await res.json();
      msg.style.display = 'block';
      if (data.ok) {{
        msg.className = 'msg ok';
        msg.textContent = 'Llamada programada para ' + sched.replace('T', ' ');
        setTimeout(() => location.reload(), 2000);
      }} else {{
        msg.className = 'msg err';
        msg.textContent = 'Error: ' + (data.error || JSON.stringify(data));
      }}
    }} catch(e) {{
      msg.style.display = 'block'; msg.className = 'msg err';
      msg.textContent = 'Error de red: ' + e.message;
    }} finally {{
      btn.disabled = false; btn.textContent = 'Programar llamada';
    }}
  }}

  async function saveSettings() {{
    const voice = document.getElementById('cfg-voice').value;
    const temperature = parseFloat(document.getElementById('cfg-temp').value);
    const btn = document.getElementById('btn-cfg');
    const msg = document.getElementById('cfg-msg');
    btn.disabled = true; btn.textContent = 'Guardando...';
    msg.style.display = 'none';
    try {{
      const res = await fetch('/settings', {{
        method: 'POST',
        headers: {{ 'Content-Type': 'application/json' }},
        body: JSON.stringify({{ voice, temperature }})
      }});
      const data = await res.json();
      msg.style.display = 'block';
      if (data.ok) {{
        msg.className = 'msg ok';
        msg.textContent = 'Guardado. Voz: ' + data.voice + ' · Temperatura: ' + data.temperature;
      }} else {{
        msg.className = 'msg err';
        msg.textContent = 'Error: ' + (data.error || JSON.stringify(data));
      }}
    }} catch(e) {{
      msg.style.display = 'block'; msg.className = 'msg err';
      msg.textContent = 'Error de red: ' + e.message;
    }} finally {{
      btn.disabled = false; btn.textContent = 'Guardar';
    }}
  }}

  async function savePrompts() {{
    const system_message = document.getElementById('cfg-system').value;
    const greeting_prompt = document.getElementById('cfg-greeting').value;
    const btn = document.getElementById('btn-prompt');
    const msg = document.getElementById('prompt-msg');
    btn.disabled = true; btn.textContent = 'Guardando...';
    msg.style.display = 'none';
    try {{
      const res = await fetch('/prompt-settings', {{
        method: 'POST',
        headers: {{ 'Content-Type': 'application/json' }},
        body: JSON.stringify({{ system_message, greeting_prompt }})
      }});
      const data = await res.json();
      msg.style.display = 'block';
      if (data.ok) {{
        msg.className = 'msg ok';
        msg.textContent = 'Prompts guardados. Aplican desde la siguiente llamada.';
      }} else {{
        msg.className = 'msg err';
        msg.textContent = 'Error: ' + (data.error || JSON.stringify(data));
      }}
    }} catch(e) {{
      msg.style.display = 'block'; msg.className = 'msg err';
      msg.textContent = 'Error de red: ' + e.message;
    }} finally {{
      btn.disabled = false; btn.textContent = 'Guardar prompts';
    }}
  }}

  async function cancelScheduled(id, btn) {{
    if (!confirm('Cancelar esta llamada programada?')) return;
    btn.disabled = true; btn.textContent = 'Cancelando...';
    try {{
      const res = await fetch('/scheduled-calls/' + id + '/cancel', {{ method: 'POST' }});
      const data = await res.json();
      if (data.ok) {{
        btn.closest('tr').style.opacity = '0.4';
        btn.textContent = 'Cancelada';
        setTimeout(() => location.reload(), 1000);
      }} else {{
        btn.disabled = false; btn.textContent = 'Cancelar';
        alert('Error: ' + data.error);
      }}
    }} catch(e) {{
      btn.disabled = false; btn.textContent = 'Cancelar';
      alert('Error de red');
    }}
  }}
</script>

</body>
</html>"""
    return HTMLResponse(html)


# =========================
# Endpoint para llamada saliente
# =========================
@app.post("/call")
async def call_outbound(request: Request):
    miss = missing_env()
    if miss:
        return JSONResponse(
            {"ok": False, "error": "Faltan variables en .env", "missing": miss},
            status_code=400,
        )

    body = await request.json()
    to = (body.get("to") or "").strip()
    
    if not to.startswith("+") or len(to) < 10:
        return JSONResponse(
            {"ok": False, "error": "Número inválido. Usa formato internacional +52..."},
            status_code=400,
        )

    try:
        client = twilio_client()
        twiml_url = f"{PUBLIC_BASE_URL}/outbound-call"
        call = client.calls.create(
            to=to,
            from_=TWILIO_FROM_NUMBER,
            url=twiml_url,
            method="POST",
            status_callback=f"{PUBLIC_BASE_URL}/call-status",
            status_callback_method="POST",
            status_callback_event=["busy", "no-answer", "failed", "completed"],
        )

        # Guardar registro en DB
        db = get_session()
        try:
            record = CallLog(phone_number=to, call_sid=call.sid, status="initiated")
            db.add(record)
            db.commit()
            print(f"DB: registro creado para llamada saliente {call.sid}")
        except Exception as db_err:
            print(f"ERROR DB outbound: {db_err}")
            db.rollback()
        finally:
            db.close()

        return JSONResponse(
            {"ok": True, "sid": call.sid, "to": to, "from": TWILIO_FROM_NUMBER}
        )
    except Exception as e:
        return JSONResponse({"ok": False, "error": str(e)}, status_code=500)


# =========================
# TwiML para llamadas ENTRANTES
# =========================
@app.post("/incoming-call")
async def incoming_call(request: Request):
    print("\n🔵 LLAMADA ENTRANTE RECIBIDA")

    form = await request.form()
    caller_number = form.get("From", "unknown")
    call_sid = form.get("CallSid", "")

    miss = missing_env()
    vr = VoiceResponse()

    if miss:
        vr.say("Error de configuración. Faltan variables en el servidor.", language="es-MX")
        return Response(str(vr), media_type="application/xml")

    # Guardar registro en DB
    if call_sid:
        db = get_session()
        try:
            record = CallLog(phone_number=caller_number, call_sid=call_sid, status="initiated")
            db.add(record)
            db.commit()
            print(f"DB: registro creado para llamada entrante {call_sid}")
        except Exception as e:
            print(f"ERROR DB incoming: {e}")
            db.rollback()
        finally:
            db.close()

    vr.say("Conectando con tu asesora.", language="es-MX")

    connect = Connect()
    connect.stream(url=build_stream_url())
    vr.append(connect)

    print("✅ TwiML enviado a Twilio")
    return Response(str(vr), media_type="application/xml")


# =========================
# TwiML para llamadas SALIENTES
# =========================
@app.post("/outbound-call")
async def outbound_call():
    print("\n🔵 LLAMADA SALIENTE - Destinatario contestó")
    
    miss = missing_env()
    vr = VoiceResponse()

    if miss:
        vr.say("Error de configuración. Faltan variables en el servidor.", language="es-MX")
        return Response(str(vr), media_type="application/xml")

    # Sin mensaje inicial para que la IA hable inmediatamente
    connect = Connect()
    connect.stream(url=build_stream_url())
    vr.append(connect)

    print("✅ TwiML enviado a Twilio")
    return Response(str(vr), media_type="application/xml")


# =========================
# Configuracion de voz en runtime
# =========================
@app.get("/settings")
def get_settings():
    return JSONResponse({
        "voice": _runtime_settings["voice"],
        "temperature": _runtime_settings["temperature"],
        "available_voices": AVAILABLE_VOICES,
    })


@app.post("/settings")
async def update_settings(request: Request):
    body = await request.json()
    voice = body.get("voice", _runtime_settings["voice"])
    try:
        temperature = round(float(body.get("temperature", _runtime_settings["temperature"])), 2)
    except (ValueError, TypeError):
        return JSONResponse({"ok": False, "error": "Temperatura invalida"}, status_code=400)

    if voice not in AVAILABLE_VOICES:
        return JSONResponse({"ok": False, "error": f"Voz invalida. Opciones: {AVAILABLE_VOICES}"}, status_code=400)
    if not (0.6 <= temperature <= 1.2):
        return JSONResponse({"ok": False, "error": "Temperatura debe estar entre 0.6 y 1.2"}, status_code=400)

    _runtime_settings["voice"] = voice
    _runtime_settings["temperature"] = temperature
    _save_settings(_runtime_settings)
    print(f"Configuracion actualizada: voz={voice}, temperatura={temperature}")
    return JSONResponse({"ok": True, "voice": voice, "temperature": temperature})


@app.post("/prompt-settings")
async def update_prompt_settings(request: Request):
    body = await request.json()
    system_message = body.get("system_message", "").strip()
    greeting_prompt = body.get("greeting_prompt", "").strip()

    _runtime_settings["system_message"] = system_message
    _runtime_settings["greeting_prompt"] = greeting_prompt
    _save_settings(_runtime_settings)
    print("Prompts actualizados desde la UI")
    return JSONResponse({"ok": True})


# =========================
# Llamadas programadas
# =========================
@app.post("/schedule-call")
async def schedule_call_endpoint(request: Request):
    miss = missing_env()
    if miss:
        return JSONResponse({"ok": False, "error": "Faltan variables en .env", "missing": miss}, status_code=400)

    body = await request.json()
    phone = (body.get("phone") or "").strip()
    scheduled_for_str = (body.get("scheduled_for") or "").strip()
    contact_name = (body.get("contact_name") or "").strip()
    custom_instructions = (body.get("custom_instructions") or "").strip()

    if not phone.startswith("+") or len(phone) < 10:
        return JSONResponse({"ok": False, "error": "Numero invalido. Usa formato +52..."}, status_code=400)

    try:
        scheduled_for = datetime.fromisoformat(scheduled_for_str)
    except (ValueError, TypeError):
        return JSONResponse({"ok": False, "error": "Fecha/hora invalida"}, status_code=400)

    if scheduled_for <= datetime.now():
        return JSONResponse({"ok": False, "error": "La fecha debe ser futura"}, status_code=400)

    db = get_session()
    try:
        sc = ScheduledCall(
            phone_number=phone,
            scheduled_for=scheduled_for,
            contact_name=contact_name or None,
            custom_instructions=custom_instructions or None,
        )
        db.add(sc)
        db.commit()
        db.refresh(sc)
        print(f"Llamada programada: {phone} para {scheduled_for}")
        return JSONResponse({"ok": True, "id": sc.id, "scheduled_for": scheduled_for_str})
    except Exception as e:
        db.rollback()
        return JSONResponse({"ok": False, "error": str(e)}, status_code=500)
    finally:
        db.close()


@app.post("/scheduled-calls/{sc_id}/cancel")
async def cancel_scheduled_call(sc_id: int):
    db = get_session()
    try:
        sc = db.query(ScheduledCall).filter(ScheduledCall.id == sc_id, ScheduledCall.status == "pending").first()
        if not sc:
            return JSONResponse({"ok": False, "error": "No encontrado o ya procesado"}, status_code=404)
        sc.status = "cancelled"
        db.commit()
        return JSONResponse({"ok": True})
    except Exception as e:
        db.rollback()
        return JSONResponse({"ok": False, "error": str(e)}, status_code=500)
    finally:
        db.close()


# =========================
# Callback de estado de llamada (Twilio)
# =========================
@app.post("/call-status")
async def call_status(request: Request):
    form = await request.form()
    call_sid = form.get("CallSid", "")
    call_status_value = form.get("CallStatus", "")
    call_duration = form.get("CallDuration", "0")

    # Twilio usa "no-answer", nosotros guardamos "no_answer"
    status_map = {
        "completed": "completed",
        "busy": "busy",
        "no-answer": "no_answer",
        "failed": "failed",
    }
    normalized = status_map.get(call_status_value, call_status_value)

    # Solo actualizar si la llamada no llegó a conectarse (esos no pasan por WebSocket)
    if call_sid and normalized in ("busy", "no_answer", "failed"):
        db = get_session()
        try:
            record = db.query(CallLog).filter(CallLog.call_sid == call_sid).first()
            if record:
                record.status = normalized
                try:
                    record.duration_seconds = int(call_duration or 0)
                except ValueError:
                    pass
                db.commit()
                print(f"DB: estado actualizado a '{normalized}' para {call_sid}")
        except Exception as e:
            print(f"ERROR DB call-status: {e}")
            db.rollback()
        finally:
            db.close()

    return Response("OK", media_type="text/plain")


# =========================
# Historial de llamadas
# =========================
def _format_duration(seconds: int) -> str:
    m, s = divmod(seconds or 0, 60)
    return f"{m:02d}m {s:02d}s"


def _status_badge(status: str) -> str:
    colors = {
        "completed": "#22c55e",
        "busy": "#f59e0b",
        "no_answer": "#f59e0b",
        "failed": "#ef4444",
        "initiated": "#94a3b8",
        "pending": "#6366f1",
        "called": "#22c55e",
        "cancelled": "#94a3b8",
    }
    labels = {
        "completed": "completada",
        "busy": "ocupado",
        "no_answer": "sin respuesta",
        "failed": "fallida",
        "initiated": "iniciando",
        "pending": "pendiente",
        "called": "ejecutada",
        "cancelled": "cancelada",
    }
    color = colors.get(status, "#94a3b8")
    label = labels.get(status, status)
    return f'<span style="background:{color};color:#fff;padding:2px 10px;border-radius:12px;font-size:12px;white-space:nowrap;">{label}</span>'


@app.get("/call-logs")
def call_logs_page():
    db = get_session()
    try:
        records = db.query(CallLog).order_by(CallLog.created_at.desc()).limit(100).all()
    finally:
        db.close()

    rows = ""
    for r in records:
        date_str = r.created_at.strftime("%Y-%m-%d %H:%M") if r.created_at else "-"
        rows += f"""
        <tr>
          <td>{r.id}</td>
          <td>{r.phone_number or "-"}</td>
          <td style="font-family:monospace;font-size:13px;">{r.call_sid or "-"}</td>
          <td>{_status_badge(r.status)}</td>
          <td>{_format_duration(r.duration_seconds)}</td>
          <td>{date_str}</td>
          <td><a href="/call-logs/{r.call_sid}" style="color:#6366f1;">Ver detalle</a></td>
        </tr>"""

    html = f"""
    <html>
    <head>
      <meta charset="utf-8">
      <title>Historial de Llamadas</title>
      <style>
        body {{ font-family: Arial, sans-serif; padding: 24px; background: #f8fafc; }}
        h1 {{ color: #1e293b; }}
        table {{ border-collapse: collapse; width: 100%; background: #fff; border-radius: 10px; overflow: hidden; box-shadow: 0 1px 4px #0001; }}
        th {{ background: #1e293b; color: #fff; padding: 10px 14px; text-align: left; font-size: 14px; }}
        td {{ padding: 9px 14px; border-bottom: 1px solid #e2e8f0; font-size: 14px; vertical-align: middle; }}
        tr:last-child td {{ border-bottom: none; }}
        tr:hover td {{ background: #f1f5f9; }}
      </style>
    </head>
    <body>
      <h1>Historial de Llamadas</h1>
      <p style="color:#64748b;">{len(records)} registro(s) encontrado(s)</p>
      <table>
        <thead>
          <tr>
            <th>#</th>
            <th>Numero</th>
            <th>Call SID</th>
            <th>Estado</th>
            <th>Duracion</th>
            <th>Fecha</th>
            <th></th>
          </tr>
        </thead>
        <tbody>{rows}</tbody>
      </table>
    </body>
    </html>"""
    return HTMLResponse(html)


@app.get("/call-logs/{call_sid}")
def call_log_detail(call_sid: str):
    db = get_session()
    try:
        record = db.query(CallLog).filter(CallLog.call_sid == call_sid).first()
    finally:
        db.close()

    if not record:
        return HTMLResponse("<h2>Registro no encontrado.</h2>", status_code=404)

    date_str = record.created_at.strftime("%Y-%m-%d %H:%M:%S") if record.created_at else "-"

    def _render_field(value, empty_msg):
        if value and value.strip():
            return value.strip().replace("\n", "<br>")
        return f'<span style="color:#94a3b8;font-style:italic;">{empty_msg}</span>'

    transcript_html = _render_field(record.transcript, "Sin transcripcion — la llamada puede estar en curso o no se capturaron datos.")
    summary_html = _render_field(record.summary, "Sin resumen — se genera al finalizar la llamada.")
    analysis_html = _render_field(record.analysis, "Sin analisis — se genera al finalizar la llamada.")

    html = f"""
    <html>
    <head>
      <meta charset="utf-8">
      <title>Detalle de Llamada</title>
      <style>
        body {{ font-family: Arial, sans-serif; padding: 24px; background: #f8fafc; max-width: 860px; margin: auto; }}
        h1 {{ color: #1e293b; }}
        h2 {{ color: #475569; font-size: 16px; margin-top: 28px; margin-bottom: 6px; }}
        .card {{ background: #fff; border-radius: 10px; padding: 16px 20px; box-shadow: 0 1px 4px #0001; margin-bottom: 16px; font-size: 14px; line-height: 1.6; }}
        .meta span {{ margin-right: 20px; color: #64748b; font-size: 14px; }}
        a {{ color: #6366f1; }}
      </style>
    </head>
    <body>
      <a href="/call-logs">&larr; Volver al historial</a>
      <h1>Detalle de Llamada</h1>
      <div class="card meta">
        <span><b>Numero:</b> {record.phone_number or "-"}</span>
        <span><b>Estado:</b> {record.status}</span>
        <span><b>Duracion:</b> {_format_duration(record.duration_seconds)}</span>
        <span><b>Fecha:</b> {date_str}</span>
      </div>
      <h2>Transcripcion</h2>
      <div class="card">{transcript_html}</div>
      <h2>Resumen</h2>
      <div class="card">{summary_html}</div>
      <h2>Analisis</h2>
      <div class="card">{analysis_html}</div>
    </body>
    </html>"""
    return HTMLResponse(html)


# =========================
# JSON API endpoints (para integración con frontend externo)
# =========================
@app.get("/api/call-logs")
def api_call_logs():
    db = get_session()
    try:
        records = db.query(CallLog).order_by(CallLog.created_at.desc()).limit(100).all()
        return JSONResponse([{
            "id": r.id,
            "phone_number": r.phone_number,
            "call_sid": r.call_sid,
            "status": r.status,
            "duration_seconds": r.duration_seconds,
            "transcript": r.transcript,
            "summary": r.summary,
            "analysis": r.analysis,
            "created_at": r.created_at.isoformat() if r.created_at else None,
        } for r in records])
    finally:
        db.close()


@app.get("/api/scheduled-calls")
def api_scheduled_calls():
    db = get_session()
    try:
        records = db.query(ScheduledCall).order_by(ScheduledCall.scheduled_for.asc()).all()
        return JSONResponse([{
            "id": r.id,
            "phone_number": r.phone_number,
            "contact_name": r.contact_name,
            "custom_instructions": r.custom_instructions,
            "scheduled_for": r.scheduled_for.isoformat() if r.scheduled_for else None,
            "status": r.status,
            "call_sid": r.call_sid,
            "error_message": r.error_message,
            "created_at": r.created_at.isoformat() if r.created_at else None,
        } for r in records])
    finally:
        db.close()


@app.get("/api/prompt-settings")
def api_get_prompt_settings():
    return JSONResponse({
        "system_message": _runtime_settings.get("system_message", ""),
        "greeting_prompt": _runtime_settings.get("greeting_prompt", ""),
    })


# =========================
# WebSocket: puente Twilio <-> OpenAI Realtime (usando aiohttp)
# =========================
@app.websocket("/media-stream")
async def media_stream(ws: WebSocket):
    print("\n🟢 WEBSOCKET: Cliente conectado")
    
    await ws.accept()
    print("✅ WebSocket aceptado")

    if not OPENAI_API_KEY:
        print("❌ ERROR: OPENAI_API_KEY vacía")
        await ws.close(code=1011)
        return

    stream_sid: Optional[str] = None
    call_sid_from_stream: Optional[str] = None
    call_start_time: Optional[float] = None
    transcript_entries: list = []
    initial_response_sent = False
    session_ready = False       # True cuando OpenAI confirma session.updated
    is_responding = False       # True cuando hay una respuesta activa de la IA
    mute_until: float = 0       # Timestamp hasta el que se silencia el mic (eco post-respuesta)

    # Construir instrucciones desde runtime settings (actualizables desde la UI)
    # Eliminar marcadores de guión como (Espera respuesta), (pausa), (Espera confirmación), etc.
    def strip_stage_directions(text: str) -> str:
        return re.sub(r'\([^)]{0,40}\)', '', text).strip()

    instructions = strip_stage_directions(
        _runtime_settings.get("system_message") or "Eres un asistente de voz util, claro y directo."
    )
    greeting = strip_stage_directions(_runtime_settings.get("greeting_prompt", ""))
    if greeting:
        instructions = f"{instructions}\n\n{greeting}"
    # Guardrail: conversación natural, sin palabras de sistema
    instructions += (
        "\n\nREGLAS ABSOLUTAS DE CONVERSACIÓN (estas reglas tienen prioridad sobre cualquier otra instrucción):\n"
        "1. Habla como un humano real en una llamada telefónica, NO como una grabadora ni un guión.\n"
        "2. Haz SOLO UNA pregunta a la vez. Después de cada pregunta, CALLA y espera a que la persona responda antes de continuar.\n"
        "3. Si tu guión tiene marcadores como '(Espera respuesta)', '(pausa)', o similares: NUNCA los digas en voz alta. Simplemente detente ahí y espera.\n"
        "4. NUNCA encadenes varias preguntas ni información seguida sin escuchar al interlocutor primero.\n"
        "5. NUNCA uses las palabras 'usuario', 'cliente', 'sistema' ni términos técnicos. Usa 'usted' o el nombre de la persona.\n"
        "6. Si la persona te interrumpe, detente inmediatamente y escúchala.\n"
        "7. Respuestas cortas y naturales. Si el humano dice poco, pregunta poco."
    )

    print(f"📝 Instructions configuradas")
    print(f"🤖 Modelo: {OPENAI_REALTIME_MODEL}")
    print(f"🎤 Voz: {VOICE_NAME}")

    openai_url = f"wss://api.openai.com/v1/realtime?model={OPENAI_REALTIME_MODEL}"
    print(f"🌐 Conectando a OpenAI...")

    headers = {
        "Authorization": f"Bearer {OPENAI_API_KEY}",
        "OpenAI-Beta": "realtime=v1",
    }

    # Conectar a OpenAI con reintentos automáticos ante errores transitorios (504, 502, 503)
    import traceback as _tb
    MAX_RETRIES = 3
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            async with aiohttp.ClientSession() as session:
                async with session.ws_connect(openai_url, headers=headers) as oai_ws:
                    print("✅ Conectado a OpenAI Realtime API")

                    # Configurar sesión con VAD optimizado
                    session_update = {
                        "type": "session.update",
                        "session": {
                            "modalities": ["audio", "text"],
                            "voice": _runtime_settings["voice"],
                            "temperature": _runtime_settings["temperature"],
                            "instructions": instructions,
                            "input_audio_format": "g711_ulaw",
                            "output_audio_format": "g711_ulaw",
                            "input_audio_transcription": {
                                "model": "whisper-1",
                                "language": "es",
                            },
                            "turn_detection": {
                                "type": "server_vad",
                                "threshold": 0.85,
                                "prefix_padding_ms": 300,
                                "silence_duration_ms": 1000,
                            },
                        },
                    }

                    await oai_ws.send_str(json.dumps(session_update))
                    print("✅ Sesión configurada con VAD optimizado")

                    async def maybe_send_greeting():
                        """Dispara el saludo solo cuando OpenAI Y Twilio ya están listos."""
                        nonlocal initial_response_sent
                        if not initial_response_sent and session_ready and stream_sid:
                            initial_response_sent = True
                            await oai_ws.send_str(json.dumps({"type": "response.create"}))
                            print("Saludo inicial activado (response.create enviado)")

                    async def twilio_to_openai():
                        """Forward audio de Twilio a OpenAI"""
                        nonlocal stream_sid, call_sid_from_stream, call_start_time, session_ready
                        try:
                            while True:
                                msg = await ws.receive_text()
                                data = json.loads(msg)
                                event = data.get("event")

                                if event == "start":
                                    stream_sid = data.get("start", {}).get("streamSid")
                                    call_sid_from_stream = data.get("start", {}).get("callSid")
                                    call_start_time = time.time()
                                    print(f"🎙️ Stream iniciado: {stream_sid}")

                                    # Buscar personalización por llamada en BD
                                    personalized = None
                                    if call_sid_from_stream:
                                        _db = get_session()
                                        try:
                                            _sc = _db.query(ScheduledCall).filter(
                                                ScheduledCall.call_sid == call_sid_from_stream
                                            ).first()
                                            if _sc and (_sc.contact_name or _sc.custom_instructions):
                                                personalized = instructions
                                                if _sc.contact_name:
                                                    personalized = (
                                                        f"NOMBRE DEL CONTACTO AL QUE LLAMAS: {_sc.contact_name}. "
                                                        f"Dirígete a esta persona por su nombre durante la llamada.\n\n"
                                                        + personalized
                                                    )
                                                if _sc.custom_instructions:
                                                    personalized += (
                                                        f"\n\nINSTRUCCIONES ESPECÍFICAS PARA ESTA LLAMADA:\n"
                                                        + strip_stage_directions(_sc.custom_instructions)
                                                    )
                                                print(f"📋 Personalización cargada para: {_sc.contact_name or call_sid_from_stream}")
                                        finally:
                                            _db.close()

                                    if personalized:
                                        # Enviar sesión personalizada; el saludo se dispara al recibir session.updated
                                        session_ready = False
                                        await oai_ws.send_str(json.dumps({
                                            "type": "session.update",
                                            "session": {"instructions": personalized}
                                        }))
                                    else:
                                        await maybe_send_greeting()

                                elif event == "media":
                                    payload_b64 = data.get("media", {}).get("payload")
                                    # Silenciar micrófono mientras IA habla y durante el periodo de eco post-respuesta
                                    if payload_b64 and not is_responding and time.time() > mute_until:
                                        await oai_ws.send_str(json.dumps({
                                            "type": "input_audio_buffer.append",
                                            "audio": payload_b64
                                        }))

                                elif event == "stop":
                                    print("🔴 Stream detenido")
                                    break

                        except WebSocketDisconnect:
                            print("🔴 Cliente desconectado")
                        except Exception as e:
                            print(f"❌ Error en twilio_to_openai: {e}")

                    async def openai_to_twilio():
                        """Forward audio de OpenAI a Twilio"""
                        nonlocal stream_sid, initial_response_sent, session_ready, is_responding, mute_until
                        try:
                            async for msg in oai_ws:
                                if msg.type == aiohttp.WSMsgType.TEXT:
                                    data = json.loads(msg.data)
                                    t = data.get("type")

                                    if t == "session.updated":
                                        session_ready = True
                                        await maybe_send_greeting()

                                    elif t == "response.created":
                                        is_responding = True

                                    elif t == "response.done":
                                        is_responding = False
                                        # 1.5s extra para que el eco residual del teléfono se disipe
                                        mute_until = time.time() + 1.5
                                        print("🤖 IA terminó de responder")
                                        await oai_ws.send_str(json.dumps({"type": "input_audio_buffer.clear"}))

                                    elif t == "input_audio_buffer.speech_started":
                                        if stream_sid:
                                            await ws.send_text(json.dumps({
                                                "event": "clear",
                                                "streamSid": stream_sid,
                                            }))
                                        if is_responding:
                                            await oai_ws.send_str(json.dumps({"type": "response.cancel"}))

                                    elif t == "conversation.item.input_audio_transcription.completed":
                                        transcript = data.get("transcript", "")
                                        print(f"👤 Usuario dijo: {transcript}")
                                        if transcript.strip():
                                            transcript_entries.append(f"Cliente: {transcript.strip()}")

                                    elif t == "response.audio_transcript.done":
                                        ai_text = data.get("transcript", "")
                                        if ai_text and ai_text.strip():
                                            transcript_entries.append(f"Asistente: {ai_text.strip()}")

                                    elif t == "response.audio.delta":
                                        delta_b64 = data.get("delta")
                                        if delta_b64 and stream_sid:
                                            await ws.send_text(json.dumps({
                                                "event": "media",
                                                "streamSid": stream_sid,
                                                "media": {"payload": delta_b64},
                                            }))

                                    elif t == "response.audio.done":
                                        print("🎵 Audio completo enviado")

                                    elif t == "error":
                                        error_info = data.get("error", {})
                                        code = error_info.get("code", "?")
                                        if code != "response_cancel_not_active":
                                            print(f"❌ OpenAI error: {code} - {error_info.get('message','')}")

                                elif msg.type == aiohttp.WSMsgType.ERROR:
                                    print(f"❌ WebSocket error: {oai_ws.exception()}")
                                    break

                        except Exception as e:
                            print(f"❌ Error en openai_to_twilio: {e}")

                    task_twilio = asyncio.create_task(twilio_to_openai())
                    task_openai = asyncio.create_task(openai_to_twilio())

                    _, pending = await asyncio.wait(
                        {task_twilio, task_openai},
                        return_when=asyncio.FIRST_COMPLETED,
                    )
                    for task in pending:
                        task.cancel()
                        try:
                            await task
                        except asyncio.CancelledError:
                            pass

            break  # Conexión exitosa — salir del loop de reintentos

        except aiohttp.WSServerHandshakeError as e:
            if e.status in (502, 503, 504) and attempt < MAX_RETRIES:
                print(f"⚠️ OpenAI no disponible ({e.status}), reintentando ({attempt}/{MAX_RETRIES})...")
                await asyncio.sleep(1.5 * attempt)
            else:
                print(f"❌ ERROR CRÍTICO al conectar con OpenAI: {e}")
                _tb.print_exc()
        except Exception as e:
            print(f"❌ ERROR CRÍTICO: {e}")
            _tb.print_exc()
            break

    # --- Post-llamada: guardar transcripcion, resumen, analisis y duracion ---
    if call_sid_from_stream:
        duration = int(time.time() - call_start_time) if call_start_time else 0
        full_transcript = "\n".join(transcript_entries)

        summary = ""
        analysis_text = ""
        if full_transcript:
            print("Generando resumen y analisis de la llamada...")
            try:
                summary = await generate_summary(full_transcript, OPENAI_API_KEY)
                analysis_text = await generate_analysis(full_transcript, OPENAI_API_KEY)
                print("Resumen y analisis generados.")
            except asyncio.CancelledError:
                print("Analisis cancelado (tarea cancelada por desconexion)")
            except Exception as e:
                print(f"ERROR generando analisis: {e}")

        db = get_session()
        try:
            record = db.query(CallLog).filter(CallLog.call_sid == call_sid_from_stream).first()
            if record:
                record.status = "completed"
                record.duration_seconds = duration
                record.transcript = full_transcript
                record.summary = summary
                record.analysis = analysis_text
                db.commit()
                print(f"DB: llamada {call_sid_from_stream} guardada. Duracion: {duration}s")
            else:
                print(f"AVISO: no se encontro registro en DB para {call_sid_from_stream}")
        except (asyncio.CancelledError, Exception) as e:
            print(f"ERROR DB post-llamada: {e}")
            db.rollback()
        finally:
            db.close()

    print("🔴 Cerrando conexiones")
    try:
        await ws.close()
    except Exception:
        pass


# =========================
# Run local
# =========================
if __name__ == "__main__":
    import uvicorn
    
    print("\n🚀 Iniciando servidor WabiA Voice Agent...")
    print(f"📍 http://0.0.0.0:{PORT}\n")
    
    uvicorn.run(app, host="0.0.0.0", port=PORT, log_level="info")
