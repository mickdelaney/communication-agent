import uvicorn
import os
import json
import logging
from fastapi import FastAPI, Request
from service_telemetry import configure_telemetry


app = FastAPI(title="Communication Workflow")
configure_telemetry(app, service_name="workflow")
logger = logging.getLogger(__name__)


@app.post('/payload')
async def getOrder(request: Request):
    data = await request.json()
    logger.info(
        'Payload received: %s',
        json.dumps(data),
        extra={'order_id': data.get('orderId')},
    )
    return {'success': True}

def main() -> None:
    # Get port from environment variable or default to 8000
    port = int(os.environ.get('PORT', 8001))
    uvicorn.run(app, host='0.0.0.0', port=port)

if __name__ == '__main__':
    main()
