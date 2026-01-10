FROM python:3.11-slim

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY ./static ./static
COPY ./templates ./templates
COPY *.py ./

# 🔥 Ensure confluent-kafka installed
RUN pip show confluent-kafka || pip install confluent-kafka

EXPOSE 5000
CMD ["python", "app.py"]

