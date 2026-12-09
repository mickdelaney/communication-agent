import uvicorn
import json
import time
import requests
import os
import uuid
from fastapi import FastAPI

base_url = os.getenv('BASE_URL', 'http://localhost') + ':' + os.getenv('DAPR_HTTP_PORT', '3500')

# Adding app id as part of the header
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
    result = requests.post(
        url='%s/payload' % (base_url),
        data=json.dumps(order),
        headers=headers
    )

    if result.ok:
        print('payload passed: ' + json.dumps(order), flush=True)
    else:
        print(f"payload failed {result.text}")

    time.sleep(1)


def main() -> None:
    # Get port from environment variable or default to 8000
    port = int(os.environ.get('PORT', 8000))
    uvicorn.run(app, host='0.0.0.0', port=port)


if __name__ == '__main__':
    main()
