FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1

WORKDIR /app

COPY requirements.txt .

RUN pip install --no-cache-dir -r requirements.txt

COPY . .

ENV STREAMLIT_SERVER_HEADLESS=true

EXPOSE 8080

# ATENÇÃO: aqui é caminho do seu app dentro do container
# se o arquivo está em app/main.py, ok; se não, ajuste
CMD ["streamlit", "run", "app.py", "--server.port=8080", "--server.address=0.0.0.0"]

