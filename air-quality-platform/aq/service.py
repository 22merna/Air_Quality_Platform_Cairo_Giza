from fastapi import FastAPI, HTTPException
from .jobs import run
app=FastAPI()

@app.get('/health')
def health(): return {'status':'up'}

@app.post('/run/{job}')
def execute(job:str,batch_id:str='manual'):
    try: return {'result':run(job,batch_id)}
    except Exception as e:
        # Internal-only service, avoid exposing secret-bearing request exceptions.
        raise HTTPException(status_code=500,detail=type(e).__name__)
