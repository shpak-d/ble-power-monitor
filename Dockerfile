FROM python:3.12-slim-bookworm
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY hybrid_monitor.py config.py power_monitor.py ble_monitor.py database.py telegram_bot.py main.py healthcheck.py ./
# Root on host D-Bus by default; drop every Linux capability in compose.
# No BlueZ daemon, USB passthrough or adapter management inside this container.
CMD ["python", "main.py"]
