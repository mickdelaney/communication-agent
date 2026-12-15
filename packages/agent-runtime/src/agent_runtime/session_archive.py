"""Immutable Strands session archives selected by a committed run checkpoint."""

from pathlib import Path, PurePosixPath
from typing import Any
from uuid import uuid4

import boto3
from strands import Agent
from strands.session.file_session_manager import FileSessionManager
from strands.session.s3_session_manager import S3SessionManager

from .content_digest import content_digest


class SessionArchive:
    """Store and restore a session at an explicit archive key."""

    def __init__(
        self, *, backend: str, directory: Path, bucket: str = '', prefix: str = ''
    ) -> None:
        if backend not in {'file', 's3'}:
            raise ValueError('Archive backend must be file or s3')
        if backend == 's3' and (not bucket or not prefix.strip('/')):
            raise ValueError('S3 archive needs a bucket and prefix')
        self.backend = backend
        self.directory = directory
        self.bucket = bucket
        self.prefix = prefix.strip('/')

    def save(
        self,
        agent: Agent,
        *,
        session_id: str,
        task_run_id: str,
        sequence: int,
        checkpoint: dict[str, Any] | None,
    ) -> str:
        boundary = {
            'task_run_id': task_run_id,
            'sequence': sequence,
            'checkpoint': checkpoint,
        }
        agent.state.set('durable_boundary', boundary)
        key = f'{task_run_id}/{sequence}/{content_digest(agent.messages)}-{uuid4().hex}'
        manager = self._manager(session_id, key)
        manager.initialize(agent)
        manager.sync_agent(agent)
        return key

    def manager(self, *, session_id: str, key: str) -> FileSessionManager | S3SessionManager:
        return self._manager(session_id, key)

    def _manager(self, session_id: str, key: str) -> FileSessionManager | S3SessionManager:
        path = PurePosixPath(key)
        if path.is_absolute() or '..' in path.parts or not path.parts:
            raise ValueError('Archive key must be a relative object key')
        if self.backend == 's3':
            session = _boto_session()
            return S3SessionManager(
                session_id,
                self.bucket,
                prefix=f'{self.prefix}/{key}',
                boto_session=session,
                endpoint_url=_s3_endpoint(),
            )
        return FileSessionManager(session_id, storage_dir=str(self.directory / key))


def _boto_session() -> boto3.Session:
    return boto3.Session(
        aws_access_key_id=_optional_env('AWS_ACCESS_KEY_ID'),
        aws_secret_access_key=_optional_env('AWS_SECRET_ACCESS_KEY'),
        region_name=_optional_env('AWS_DEFAULT_REGION') or 'us-east-1',
    )


def _s3_endpoint() -> str | None:
    return _optional_env('AGENT_S3_ENDPOINT')


def _optional_env(name: str) -> str | None:
    import os

    return os.getenv(name)
