# Використовуємо базовий образ з Python
FROM python:3.11-slim

# Встановлення робочої директорії в контейнері
WORKDIR /app

# Копіюємо файли проєкту в контейнер
COPY . /app

# Встановлюємо залежності з requirements.txt
RUN pip install --no-cache-dir -r requirements2.txt

# Відкриваємо порт 8001 для зовнішнього доступу
EXPOSE 8001

# Команда для запуску FastAPI через uvicorn
CMD ["uvicorn", "server:app", "--host", "0.0.0.0", "--port", "8001"]
