import os

import uvicorn
from fastapi import FastAPI
from service_telemetry import configure_telemetry

app = FastAPI(title='Support Ticket Workflows')
configure_telemetry(app, service_name='workflow')


@app.get('/health')
def health() -> dict[str, str]:
    return {'status': 'healthy'}


def main() -> None:
    # Get port from environment variable or default to 8001.
    port = int(os.environ.get('PORT', 8001))
    uvicorn.run(app, host='0.0.0.0', port=port)


if __name__ == '__main__':
    main()
