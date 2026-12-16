# Contexto de build: raiz do repositório (para copiar também o código dos processos,
# exibido na página /codigo do painel).
FROM python:3.12-slim
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
WORKDIR /app
COPY monitor/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY monitor/causality.py monitor/app.py ./
COPY monitor/static ./static
COPY process/clocks.py process/app.py ./source/
EXPOSE 8080
CMD ["uvicorn", "app:app", "--host", "0.0.0.0", "--port", "8080", "--log-level", "warning"]
