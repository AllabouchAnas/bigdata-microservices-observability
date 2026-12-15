FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt ./requirements.txt
RUN pip install --no-cache-dir -r requirements.txt
COPY locustfile.py scenario.py ./
CMD ["locust", "-f", "/app/locustfile.py", "--web-host", "0.0.0.0"]
