FROM python:3.13-alpine

WORKDIR /srv
COPY server.py /srv/server.py

ENV PORT=8080
ENV WARMUP_SECONDS=5

ENTRYPOINT ["python3", "/srv/server.py"]
