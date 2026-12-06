FROM python:3.12-slim

WORKDIR /service
# Every package pinned (requirements.lock, from requirements.txt by uv pip compile
# --universal): a release upstream cannot change what CI tests against.
COPY requirements.lock .
RUN pip install --no-cache-dir -r requirements.lock
COPY app ./app

EXPOSE 8000
HEALTHCHECK --interval=2s --timeout=5s --retries=30 \
    CMD python -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8000/health')"
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]
