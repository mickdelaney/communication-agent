allow_k8s_contexts('kind-communication-agent')

docker_build(
    'communication-agent/api:dev',
    '.',
    dockerfile='docker/Dockerfile',
    ignore=['packages/workflow/src'],
    build_args={
        'PACKAGE': 'api',
        'APP_MODULE': 'api.app:app',
        'APP_PORT': '8000',
        'APP_SOURCE': '/app/packages/api/src',
        'DEBUG_PORT': '5678',
    },
    live_update=[
        sync('packages/api/src', '/app/packages/api/src'),
    ],
)

docker_build(
    'communication-agent/workflow:dev',
    '.',
    dockerfile='docker/Dockerfile',
    ignore=['packages/api/src'],
    build_args={
        'PACKAGE': 'workflow',
        'APP_MODULE': 'workflow.app:app',
        'APP_PORT': '8001',
        'APP_SOURCE': '/app/packages/workflow/src',
        'DEBUG_PORT': '5679',
    },
    live_update=[
        sync('packages/workflow/src', '/app/packages/workflow/src'),
    ],
)

k8s_yaml([
    'k8s/namespace.yaml',
    'k8s/observability.yaml',
    'k8s/apps.yaml',
])

k8s_resource(
    'aspire-dashboard',
    port_forwards=[
        port_forward(18888, 18888, name='Aspire dashboard'),
    ],
)

k8s_resource(
    'workflow',
    resource_deps=['aspire-dashboard'],
    port_forwards=[
        port_forward(8001, 8001, name='Workflow'),
        port_forward(5679, 5679, name='PyCharm debugger'),
    ],
)

k8s_resource(
    'api',
    resource_deps=['workflow'],
    port_forwards=[
        port_forward(8000, 8000, name='API'),
        port_forward(5678, 5678, name='PyCharm debugger'),
    ],
)
