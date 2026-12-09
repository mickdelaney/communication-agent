import uvicorn
import os
import json
from fastapi import FastAPI, Request


app = FastAPI(title="Communication Workflow")


@app.post('/payload')
async def getOrder(request: Request):
    data = await request.json()
    print('Payload received : ' + json.dumps(data), flush=True)
    return {'success': True}

def main() -> None:
    # Get port from environment variable or default to 8000
    port = int(os.environ.get('PORT', 8001))
    uvicorn.run(app, host='0.0.0.0', port=port)

if __name__ == '__main__':
    main()
