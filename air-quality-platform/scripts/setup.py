"""One-time local configuration, no external dependencies. Never overwrites .env."""
import base64
import json
import secrets
from pathlib import Path
root=Path(__file__).resolve().parents[1]
path=root/'.env'
if not path.exists():
    text=(root/'.env.example').read_text()
    keys=['MINIO_ROOT_PASSWORD','MSSQL_SA_PASSWORD','POSTGRES_PASSWORD','AIRFLOW_ADMIN_PASSWORD',
          'AIRFLOW_WEBSERVER_SECRET_KEY','SUPERSET_ADMIN_PASSWORD','SUPERSET_SECRET_KEY']
    for key in keys:
        text=text.replace(key+'=\n',key+'=Aq9'+secrets.token_hex(20)+'\n')
    text=text.replace('AIRFLOW_FERNET_KEY=\n','AIRFLOW_FERNET_KEY='+base64.urlsafe_b64encode(secrets.token_bytes(32)).decode()+'\n')
    path.write_text(text)
    try: path.chmod(0o600)
    except OSError: pass
    print('Created .env with local passwords. Add your OpenAQ API key without sharing it.')
else: print('.env already exists; kept unchanged.')
(root/'data').mkdir(exist_ok=True)
print('Configure verified stations in config/stations.json. See START_HERE_AR.md.')
