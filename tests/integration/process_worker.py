"""Container entrypoint used by PostgreSQL process-manager crash tests."""

import logging
import os
import sys
import time

from api.support_triage_process import SUPPORT_TRIAGE_AGENT, support_triage_transition
from sqlalchemy import create_engine
from strands_postgres import AgentProcessRuntime

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s %(levelname)s %(name)s %(message)s',
    stream=sys.stdout,
)

engine = create_engine(os.environ['DATABASE_URL'], pool_pre_ping=True)
runtime = AgentProcessRuntime(
    engine=engine,
    agents={SUPPORT_TRIAGE_AGENT: support_triage_transition},
    worker_count=1,
    poll_interval_seconds=0.1,
    lease_seconds=int(os.getenv('AGENT_PROCESS_LEASE_SECONDS', '15')),
    max_attempts=4,
    dispatch_backend=os.getenv('PROCESS_MANAGER_DISPATCH', 'poll'),
)
runtime.start()
print('PG_AGENT_WORKER_READY', flush=True)

try:
    while True:
        time.sleep(1)
except KeyboardInterrupt:
    runtime.stop()
    engine.dispose()
