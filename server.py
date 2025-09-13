import os
import asyncio
from fastapi import FastAPI, WebSocket, WebSocketDisconnect, Query
from motor.motor_asyncio import AsyncIOMotorClient
from dotenv import load_dotenv
from typing import List

# Завантажуємо .env
load_dotenv()

MONGO_URI = os.getenv("MONGODB_URI")
MONGO_DB = os.getenv("MONGODB_DATABASE")
MONGO_COLLECTION = os.getenv("MONGODB_COLLECTION")
SECRET_TOKEN = os.getenv("SECRET_TOKEN")

# Ініціалізація FastAPI
app = FastAPI()

# MongoDB клієнт
client = AsyncIOMotorClient(MONGO_URI)
db = client[MONGO_DB]
collection = db[MONGO_COLLECTION]

# Список активних WebSocket підключень
active_connections: List[WebSocket] = []


async def broadcast_message(message: dict):
    """Розсилає повідомлення всім активним клієнтам"""
    disconnected = []
    for ws in active_connections:
        try:
            await ws.send_json(message)
        except Exception:
            disconnected.append(ws)

    # Відключаємо мертвих клієнтів
    for ws in disconnected:
        active_connections.remove(ws)


@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket, pair: str = Query(...), token: str = Query(...)):
    """WebSocket endpoint з авторизацією токеном"""
    if token != SECRET_TOKEN:
        await websocket.close(code=1008)  # Policy Violation
        return

    await websocket.accept()
    active_connections.append(websocket)
    print(f"Клієнт підключився: {pair}")

    try:
        while True:
            # WebSocket відкритий, але ми не очікуємо повідомлень від клієнта
            await asyncio.sleep(1)
    except WebSocketDisconnect:
        print(f"Клієнт {pair} відключився")
        active_connections.remove(websocket)


@app.on_event("startup")
async def start_change_stream():
    """Слухаємо зміни у MongoDB колекції"""
    async def watch_collection():
        async with collection.watch() as stream:
            async for change in stream:
                if change["operationType"] == "insert":
                    new_doc = change["fullDocument"]
                    print("Новий документ:", new_doc)
                    await broadcast_message(new_doc)

    asyncio.create_task(watch_collection())
