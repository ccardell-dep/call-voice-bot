# 📞 Twilio → OpenAI Realtime Voice Bot (FastAPI)

> Plataforma de **asistente de voz en tiempo real** que permite a usuarios llamar a un número de **Twilio** y mantener una conversación natural por voz con **OpenAI**, utilizando streaming de audio y una arquitectura preparada para **entornos productivos**.

---

## 🚀 Descripción general

Este proyecto implementa un **bot telefónico inteligente** que responde por voz en tiempo real.  
El usuario llama desde su celular a un número de Twilio y conversa de manera fluida con un asistente basado en **OpenAI**, sin latencias perceptibles.

Está diseñado para:
- Uso empresarial
- Automatización de llamadas
- Atención a clientes
- Integración con flujos externos (n8n, CRMs, Sheets, etc.)
- Despliegue 24/7 en servidor (VPS)

---

## 🧠 ¿Qué hace este sistema?

✔️ Recibe llamadas telefónicas reales  
✔️ Procesa audio en tiempo real vía WebSockets  
✔️ Transcribe y entiende la voz del usuario  
✔️ Genera respuestas con OpenAI  
✔️ Devuelve la respuesta en **voz natural**  
✔️ Funciona con HTTPS / WSS  
✔️ Preparado para Docker y producción  

---
Usuario (Llamada telefónica)
↓
Twilio Voice / Media Streams
↓
FastAPI (WebSocket Server)
↓
OpenAI (LLM + Streaming)
↓
Respuesta de voz en tiempo real


> La arquitectura es modular, escalable y fácilmente integrable con otros servicios empresariales.

---

## 🧩 Tecnologías utilizadas

- **Python 3.10+**
- **FastAPI**
- **WebSockets (WSS)**
- **Twilio Voice API**
- **OpenAI API**
- **Docker / Docker Compose**
- **Ngrok o dominio HTTPS**
- **Git & GitHub (SSH)**

---

## ⚙️ Requisitos

- Python **3.10 o superior**
- Cuenta de **Twilio** con número activo
- **API Key de OpenAI**
- Dominio público con HTTPS o Ngrok
- Docker (opcional, recomendado)

---

## 🖥️ Instalación local (modo desarrollo)

```bash
python -m venv venv

# Windows
venv\Scripts\activate

# Mac / Linux
source venv/bin/activate

pip install -r requirements.txt
```

## 🔐 Variables de entorno

Crea un archivo .env basado en .env.example:
```
OPENAI_API_KEY=sk-xxxx
TWILIO_ACCOUNT_SID=ACxxxx
TWILIO_AUTH_TOKEN=xxxx
TWILIO_PHONE_NUMBER=+52xxxxxxxxxx
PUBLIC_URL=https://tudominio.com
```
## ▶️ Ejecución del servidor
```
uvicorn main:app --host 0.0.0.0 --port 8000
```
## 🐳 Ejecución con Docker 
```
docker compose up --build
```
Uso para:

VPS
Ejecución continua 24/7
Entornos productivos




## 🧠 Configuración del Prompt y Base de Conocimiento

El comportamiento del asistente de voz se controla directamente desde el backend en **FastAPI**.

### 📍 Prompt base del asistente
El prompt principal se define en el archivo: main.py


Dentro de este archivo se configura el **mensaje de sistema** que indica al modelo:
- Cómo debe comportarse durante la llamada
- Qué rol cumple (ventas, soporte, informativo, etc.)
- El tono y estilo de respuesta

Modificar este prompt permite cambiar el comportamiento del asistente sin alterar la lógica del sistema.

### 📍 Base de conocimiento
La base de conocimiento se envía como **contexto adicional** junto con el prompt base.

Aquí se coloca información específica como:
- Datos de la empresa
- Servicios o productos
- Reglas de atención
- Respuestas esperadas

Al actualizar este contenido, el asistente responde utilizando información controlada y coherente durante toda la llamada.

Este diseño permite adaptar el asistente a distintos escenarios simplemente modificando el prompt y el contexto, sin necesidad de reescribir el sistema.

## 🔧 Qué parte exacta

SYSTEM_PROMPT = 
"""
Eres un asistente de voz profesional.
Responde de forma clara, breve y educada.
Ayuda al usuario según la información proporcionada.
"""

## 👉 Aquí es donde se cambia:

El comportamiento del bot

El rol (ventas, soporte, atención a clientes)

La personalidad

Y justo debajo o junto a eso se agrega la base de conocimiento, por ejemplo:

KNOWLEDGE_BASE = 
"""
Información de la empresa:
- Horarios de atención
- Servicios disponibles
- Políticas internas
"""





