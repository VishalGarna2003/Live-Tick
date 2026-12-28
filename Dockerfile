FROM python:3.12-slim

WORKDIR /app

# Dependencies pehle copy karo (build caching ke liye)
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Project code copy karo
COPY . .

EXPOSE 8000

CMD ["uvicorn", "app:app", "--host", "0.0.0.0", "--port", "8000", "--ws", "wsproto"]
