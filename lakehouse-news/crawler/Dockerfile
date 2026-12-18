FROM python:3.12-slim
RUN pip install --no-cache-dir requests==2.34.2 beautifulsoup4==4.15.0 lxml==6.2.1 kafka-python==3.0.13
WORKDIR /app
COPY crawler.py .
ENTRYPOINT ["python", "-u", "crawler.py"]
