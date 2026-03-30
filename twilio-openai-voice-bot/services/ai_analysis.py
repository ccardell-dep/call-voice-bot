import aiohttp
import json


async def generate_summary(transcript: str, api_key: str) -> str:
    """Genera un resumen corto de la conversacion usando OpenAI Chat Completions."""
    if not transcript.strip():
        return "Sin transcripcion disponible."

    url = "https://api.openai.com/v1/chat/completions"
    headers = {
        "Authorization": f"Bearer {api_key}",
        "Content-Type": "application/json",
    }
    payload = {
        "model": "gpt-4o-mini",
        "messages": [
            {
                "role": "system",
                "content": (
                    "Eres un asistente que resume conversaciones telefonicas de forma concisa. "
                    "Responde solo con el resumen en 2-3 oraciones, sin preambulos."
                ),
            },
            {
                "role": "user",
                "content": f"Resume esta conversacion telefonica:\n\n{transcript}",
            },
        ],
        "max_tokens": 250,
        "temperature": 0.3,
    }

    async with aiohttp.ClientSession() as session:
        async with session.post(url, headers=headers, json=payload) as resp:
            data = await resp.json(content_type=None)
            if resp.status != 200:
                print(f"OpenAI API error {resp.status}: {data}")
                return "Error al generar resumen."
            choices = data.get("choices") or []
            if not choices:
                return "Sin resumen disponible."
            return choices[0]["message"]["content"].strip()


async def generate_analysis(transcript: str, api_key: str) -> str:
    """Genera un analisis simple de la conversacion: nivel de interes, resultado y siguiente accion."""
    if not transcript.strip():
        return "Sin datos para analizar."

    url = "https://api.openai.com/v1/chat/completions"
    headers = {
        "Authorization": f"Bearer {api_key}",
        "Content-Type": "application/json",
    }
    payload = {
        "model": "gpt-4o-mini",
        "messages": [
            {
                "role": "system",
                "content": (
                    "Eres un analista de llamadas de ventas. "
                    "Analiza conversaciones y da recomendaciones concretas y breves. "
                    "Estructura tu respuesta en 3 puntos: "
                    "1) Nivel de interes del cliente, "
                    "2) Resultado de la llamada, "
                    "3) Siguiente accion recomendada."
                ),
            },
            {
                "role": "user",
                "content": f"Analiza esta conversacion:\n\n{transcript}",
            },
        ],
        "max_tokens": 250,
        "temperature": 0.3,
    }

    async with aiohttp.ClientSession() as session:
        async with session.post(url, headers=headers, json=payload) as resp:
            data = await resp.json(content_type=None)
            if resp.status != 200:
                print(f"OpenAI API error {resp.status}: {data}")
                return "Error al generar analisis."
            choices = data.get("choices") or []
            if not choices:
                return "Sin analisis disponible."
            return choices[0]["message"]["content"].strip()
