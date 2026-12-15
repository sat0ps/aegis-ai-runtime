"""Deterministic synthetic provider. Not an LLM."""
from fastapi import FastAPI, Request
from fastapi.responses import StreamingResponse
import json
app = FastAPI()
@app.post('/v1/chat/completions')
async def complete(request: Request):
    body = await request.json()
    if body.get('stream'):
        async def chunks():
            yield 'data: ' + json.dumps({'choices':[{'delta':{'content':'Synthetic response'}}]}) + '\n\n'
            yield 'data: [DONE]\n\n'
        return StreamingResponse(chunks(), media_type='text/event-stream')
    return {'model':body['model'], 'choices':[{'message':{'role':'assistant','content':'Synthetic response'}}], 'usage':{'prompt_tokens':0,'completion_tokens':0,'total_tokens':0}}
