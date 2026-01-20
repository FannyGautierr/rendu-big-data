FROM python:3.11-slim

WORKDIR /app

RUN pip install --no-cache-dir \
    flask \
    pymongo \
    prefect \
    minio \
    pandas \
    pyarrow \
    python-dotenv

COPY ./api /app/api

WORKDIR /app/api

EXPOSE 5001

CMD ["python", "script.py"]