FROM python:3.12-slim

WORKDIR /app
RUN addgroup --system appgroup && adduser --system --ingroup appgroup appuser

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY obs_lib ./obs_lib
COPY services/payment/app.py ./app.py

USER appuser
EXPOSE 8004
CMD ["gunicorn", "-w", "1", "--threads", "8", "-b", "0.0.0.0:8004", "app:app"]
