"""Controllable OpenAI-compatible streaming endpoint for process crash tests."""

import json
import re
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any


class OpenAIStreamingStub:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._requests: list[dict[str, Any]] = []
        self._block_next_request = False
        self._request_entered = threading.Event()
        self._release_request = threading.Event()
        owner = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = 'HTTP/1.1'

            def log_message(self, format: str, *args: Any) -> None:
                return

            def do_POST(self) -> None:
                if not self.path.endswith('/chat/completions'):
                    self.send_error(404)
                    return
                size = int(self.headers.get('Content-Length', '0'))
                payload = json.loads(self.rfile.read(size))
                with owner._lock:
                    owner._requests.append(payload)
                    should_block = owner._block_next_request
                    if should_block:
                        owner._block_next_request = False
                if should_block:
                    owner._request_entered.set()
                    if not owner._release_request.wait(timeout=120):
                        self.send_error(504, 'Test stub was not released')
                        return

                prompt = _last_user_prompt(payload)
                step = _step_from_prompt(prompt)
                answer = f'stub-answer-{len(owner.requests)}-step-{step}'
                body = _streaming_response(answer, str(payload.get('model', 'stub-model')))
                self.send_response(200)
                self.send_header('Content-Type', 'text/event-stream')
                self.send_header('Cache-Control', 'no-cache')
                self.send_header('Content-Length', str(len(body)))
                self.send_header('Connection', 'close')
                self.end_headers()
                try:
                    self.wfile.write(body)
                    self.wfile.flush()
                except BrokenPipeError, ConnectionResetError:
                    # Expected when the test kills the worker during a blocked call.
                    return

        self._server = ThreadingHTTPServer(('0.0.0.0', 0), Handler)
        self._server.daemon_threads = True
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)

    @property
    def port(self) -> int:
        return int(self._server.server_address[1])

    @property
    def requests(self) -> list[dict[str, Any]]:
        with self._lock:
            return list(self._requests)

    def start(self) -> None:
        self._thread.start()

    def stop(self) -> None:
        self.release_request()
        self._server.shutdown()
        self._server.server_close()
        self._thread.join(timeout=2)

    def block_next_request(self) -> None:
        self._request_entered.clear()
        self._release_request.clear()
        with self._lock:
            self._block_next_request = True

    def wait_until_request_blocked(self, timeout: float = 30) -> bool:
        return self._request_entered.wait(timeout)

    def release_request(self) -> None:
        self._release_request.set()


def _last_user_prompt(payload: dict[str, Any]) -> str:
    messages = payload.get('messages', [])
    for message in reversed(messages):
        if message.get('role') == 'user':
            content = message.get('content', '')
            if isinstance(content, str):
                return content
            if isinstance(content, list):
                return ' '.join(str(block.get('text', '')) for block in content)
    return ''


def _step_from_prompt(prompt: str) -> int:
    match = re.search(r'Current step:.*?\b(\d+)\b', prompt)
    if match:
        return int(match.group(1))
    step_text = prompt.split('Current step:', maxsplit=1)[-1].lower()
    steps = (
        'classify the customer issue',
        'list the important facts',
        'recommend the safest useful next action',
        'draft a concise response',
    )
    for index, marker in enumerate(steps, start=1):
        if marker in step_text:
            return index
    return 0


def _streaming_response(content: str, model: str) -> bytes:
    created = int(time.time())
    completion_id = f'chatcmpl-test-{created}'
    chunks = [
        {
            'id': completion_id,
            'object': 'chat.completion.chunk',
            'created': created,
            'model': model,
            'choices': [{'index': 0, 'delta': {'role': 'assistant'}, 'finish_reason': None}],
        },
        {
            'id': completion_id,
            'object': 'chat.completion.chunk',
            'created': created,
            'model': model,
            'choices': [{'index': 0, 'delta': {'content': content}, 'finish_reason': None}],
        },
        {
            'id': completion_id,
            'object': 'chat.completion.chunk',
            'created': created,
            'model': model,
            'choices': [{'index': 0, 'delta': {}, 'finish_reason': 'stop'}],
        },
        {
            'id': completion_id,
            'object': 'chat.completion.chunk',
            'created': created,
            'model': model,
            'choices': [],
            'usage': {'prompt_tokens': 1, 'completion_tokens': 1, 'total_tokens': 2},
        },
    ]
    return (
        ''.join(f'data: {json.dumps(chunk)}\n\n' for chunk in chunks).encode() + b'data: [DONE]\n\n'
    )
