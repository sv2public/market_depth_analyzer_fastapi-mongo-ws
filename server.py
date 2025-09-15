import os
import asyncio
from datetime import datetime
from urllib.parse import quote_plus
from fastapi import FastAPI, WebSocket, WebSocketDisconnect, Query
from motor.motor_asyncio import AsyncIOMotorClient
from dotenv import load_dotenv
from typing import List
from contextlib import asynccontextmanager
from bson import ObjectId
from apscheduler.schedulers.asyncio import AsyncIOScheduler


# Load .env file
load_dotenv()

MONGODB_DATABASE = os.getenv("MONGODB_DATABASE")
#MONGODB_COLLECTION = os.getenv("MONGODB_COLLECTION")
MONGODB_HOST = os.getenv("MONGODB_HOST", "localhost")
MONGODB_PORT = int(os.getenv("MONGODB_PORT", 27017))
MONGODB_USER = os.getenv("MONGODB_USER")
MONGODB_PASSWORD = os.getenv("MONGODB_PASSWORD")
SECRET_TOKEN = os.getenv("SECRET_TOKEN")

# Encode password for URI
encoded_password = quote_plus(MONGODB_PASSWORD)
MONGODB_URI = f"mongodb://{MONGODB_USER}:{encoded_password}@{MONGODB_HOST}:{MONGODB_PORT}"

# Глобальні змінні, які будуть доступні в lifespan контексті та інших функціях
db_client = None
db = None
db_collection = None
scheduler = None
last_document = None

# глобальна мапа: pair -> (scheduler, job_id, active_connections)
schedulers: dict[str, dict] = {}

# Створюємо асинхронну подію для сигналізації про нові дані
new_data_event = asyncio.Event()

async def read_latest_document():
    """
    Асинхронна функція для читання останнього документа з колекції.
    """
    global last_document, db_collection
    try:
        # Шукаємо документ за датою створення
        doc = await db_collection.find_one(sort=[("createdAt", -1)])

        if doc:
            # Конвертуємо ObjectID в рядок для порівняння та передачі через JSON
            doc["_id"] = str(doc["_id"])
            
            # Перевіряємо, чи документ справді новий
            if last_document is None or doc["_id"] != last_document["_id"]:
                last_document = doc
                print(f"Read new document: {doc['_id']}")
                print(schedulers)
                # Сигналізуємо WebSocket-у про нові дані
                new_data_event.set()
                #print(new_data_event)
    except Exception as e:
        print(f"Error reading from MongoDB: {e}")


def convert_document(doc: dict) -> dict:
    """
    Рекурсивно конвертує всі datetime в ISO-рядки.
    """
    for key, value in doc.items():
        if isinstance(value, datetime):
            doc[key] = value.isoformat()
        elif isinstance(value, dict):
            doc[key] = convert_document(value)
        elif isinstance(value, list):
            doc[key] = [v.isoformat() if isinstance(v, datetime) else v for v in value]
    return doc


# Використання lifespan для управління ресурсами
@asynccontextmanager
async def lifespan(app: FastAPI):
    """
    Контекстний менеджер для управління життєвим циклом додатка.
    Запускає ресурси при старті та очищає їх при зупинці.
    """
    global db, db_client, scheduler

    # ---- Фаза запуску ----
    print("Application startup: Initializing resources...")
    db_client = AsyncIOMotorClient(MONGODB_URI, authSource=MONGODB_DATABASE, authMechanism="SCRAM-SHA-256")
    db = db_client[MONGODB_DATABASE]

    #db_collection = db[MONGODB_COLLECTION]
    #scheduler = AsyncIOScheduler()
    #scheduler.add_job(read_latest_document, "interval", seconds=2)
    #scheduler.start()
    
    yield  # Додаток працює тут

    # ---- Фаза завершення ----
    print("Application shutdown: Releasing resources...")
    if scheduler is not None:
        scheduler.shutdown(wait=False)
    if db_client is not None:
        db_client.close()


app = FastAPI(lifespan=lifespan)


# Ендпоінт для WebSocket
@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket, pair: str = Query(...), token: str = Query(...)):
    global schedulers, db, db_collection

    collection_name = "data_" + pair
    db_collection = db[collection_name]

    if pair not in schedulers:
        scheduler = AsyncIOScheduler()
        job = scheduler.add_job(read_latest_document, "interval", seconds=2)
        scheduler.start()
        schedulers[pair] = {
            "scheduler": scheduler,
            "job_id": job.id,
            "connections": 0
        }

    schedulers[pair]["connections"] += 1

    if token != SECRET_TOKEN:
        await websocket.close(code=1008)
        schedulers[pair]["connections"] -= 1
        return

    await websocket.accept()
    try:
        if last_document:
            safe_doc = convert_document(last_document.copy())
            await websocket.send_json(safe_doc)

        while True:
            await new_data_event.wait()
            if last_document:
                safe_doc = convert_document(last_document.copy())
                await websocket.send_json(safe_doc)
            new_data_event.clear()

    except WebSocketDisconnect:
        print(f"Client disconnected from {pair}")
    finally:
        schedulers[pair]["connections"] -= 1
        # Якщо більше немає клієнтів — прибираємо job і scheduler
        if schedulers[pair]["connections"] <= 0:
            schedulers[pair]["scheduler"].remove_job(schedulers[pair]["job_id"])
            schedulers[pair]["scheduler"].shutdown(wait=False)
            del schedulers[pair]
