FROM python:3.11-slim

WORKDIR /app

# Install required packages
RUN pip install nats-py ujson

# Copy application
COPY app.py .

# Run the application
CMD ["python", "app.py"]
