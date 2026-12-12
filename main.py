import os, json, asyncio
from datetime import datetime, timezone
from fastapi import FastAPI, Query
from fastapi.responses import HTMLResponse, StreamingResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
import httpx

API_KEY = os.getenv("OTCHARTS_API_KEY", "").strip()
BASE = "https://otcharts.com"
app = FastAPI(title="Pocket Signal Bot V3")

app.mount("/static", StaticFiles(directory="static"), name="static")

@app.get("/", response_class=HTMLResponse)
async def home():
    with open("static/index.html", "r", encoding="utf-8") as f:
        return f.read()

@app.get("/api/status")
async def status():
    return {"configured": bool(API_KEY), "provider": "OTCharts", "mode": "read-only"}

@app.get("/api/symbols")
async def symbols():
    if not API_KEY:
        return JSONResponse({"error": "На сервері ще не задано OTCHARTS_API_KEY."}, status_code=503)
    async with httpx.AsyncClient(timeout=20) as client:
        r = await client.get(f"{BASE}/v1/symbols", params={"venue":"otc"},
                             headers={"Authorization": f"Bearer {API_KEY}"})
    return JSONResponse(r.json(), status_code=r.status_code)

@app.get("/api/stream")
async def stream(symbol: str = Query(..., min_length=3, max_length=40)):
    if not API_KEY:
        return JSONResponse({"error": "Не налаштовано ключ OTCharts на сервері."}, status_code=503)

    async def events():
        url = f"{BASE}/v1/stream"
        params = {"venue": "otc", "symbol": symbol}
        headers = {"Authorization": f"Bearer {API_KEY}", "Accept": "text/event-stream"}
        try:
            async with httpx.AsyncClient(timeout=None) as client:
                async with client.stream("GET", url, params=params, headers=headers) as resp:
                    if resp.status_code != 200:
                        body = await resp.aread()
                        yield f"event: error\ndata: {json.dumps({'status':resp.status_code,'message':body.decode('utf-8','replace')})}\n\n"
                        return
                    event_name = "message"
                    async for line in resp.aiter_lines():
                        if line.startswith("event:"):
                            event_name = line[6:].strip()
                        elif line.startswith("data:"):
                            payload = line[5:].strip()
                            yield f"event: {event_name}\ndata: {payload}\n\n"
                        elif line == "":
                            event_name = "message"
        except Exception as e:
            yield f"event: error\ndata: {json.dumps({'message':str(e)})}\n\n"

    return StreamingResponse(events(), media_type="text/event-stream",
        headers={"Cache-Control":"no-cache","X-Accel-Buffering":"no"})

@app.get("/health")
async def health():
    return {"ok": True}
