import uvicorn
import json
import requests
import os
import uuid
from fastapi import FastAPI, HTTPException

base_url = os.getenv('DAPR_HTTP_ENDPOINT') or (
    os.getenv('BASE_URL', 'http://localhost') + ':' + os.getenv('DAPR_HTTP_PORT', '3500')
)

# Dapr resolves the target app from this header.
headers = {'dapr-app-id': 'workflow', 'content-type': 'application/json'}

app = FastAPI(title="Communication API")

@app.get('/health')
def health_check():
    """Health check endpoint for the load balancer."""
    return {"status": "healthy"}

@app.get('/')
def home():
    order = {'orderId': f"{uuid.uuid4()}"}

    # Invoking a service
    try:
        result = requests.post(
            f'{base_url}/payload',
            json=order,
            headers=headers,
            timeout=5,
        )
        result.raise_for_status()
    except requests.RequestException as exc:
        raise HTTPException(
            status_code=503,
            detail='Could not deliver payload to the workflow service',
        ) from exc

    print('payload passed: ' + json.dumps(order), flush=True)
    return {'success': True, 'orderId': order['orderId']}


def main() -> None:
    # Get port from environment variable or default to 8000
    port = int(os.environ.get('PORT', 8000))
    uvicorn.run(app, host='0.0.0.0', port=port)


if __name__ == '__main__':
    main()
