FROM apache/superset:4.1.1
USER root
RUN pip install --no-cache-dir pymssql==2.3.2 psycopg2-binary==2.9.10 requests==2.32.3
COPY docker/superset_config.py /app/pythonpath/superset_config.py
COPY docker/init_superset.py /app/init_superset.py
USER superset
