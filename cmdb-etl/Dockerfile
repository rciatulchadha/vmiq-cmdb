FROM python:3.12-slim

RUN groupadd -g 1001 vmiq && \
    useradd -u 1001 -g vmiq -s /bin/sh -m vmiq

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY cmdb_etl/ ./cmdb_etl/

RUN chown -R 1001:1001 /app && chmod -R g=u /app

USER 1001

CMD ["python", "-m", "cmdb_etl.job"]
