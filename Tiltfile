allow_k8s_contexts('kind-communication-agent')

load('ext://helm_resource', 'helm_repo', 'helm_resource')

helm_repo(
    'rustfs',
    'https://charts.rustfs.com',
    resource_name='rustfs-chart-repo',
)

local_resource(
    'dev-storage-credentials',
    cmd='./scripts/dev-storage-credentials.sh',
    deps=['scripts/dev-storage-credentials.sh'],
    allow_parallel=False,
)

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
        sync('packages/domain/src', '/app/packages/domain/src'),
        sync('packages/telemetry/src', '/app/packages/telemetry/src'),
    ],
)

docker_build(
    'communication-agent/agent:dev',
    '.',
    dockerfile='docker/Dockerfile',
    ignore=['packages/workflow/src'],
    build_args={
        'PACKAGE': 'api',
        'APP_MODULE': 'api.agent_app:app',
        'APP_PORT': '8002',
        'APP_SOURCE': '/app/packages/api/src',
        'DEBUG_PORT': '5680',
    },
    live_update=[
        sync('packages/api/src', '/app/packages/api/src'),
        sync('packages/strands-integration/src', '/app/packages/strands-integration/src'),
        sync('packages/strands-dapr/src', '/app/packages/strands-dapr/src'),
        sync('packages/strands-governance/src', '/app/packages/strands-governance/src'),
        sync('packages/strands-postgres/src', '/app/packages/strands-postgres/src'),
        sync('packages/telemetry/src', '/app/packages/telemetry/src'),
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
    'k8s/dapr-state-store.yaml',
    'k8s/apps.yaml',
    'k8s/postgres.yaml',
])

helm_resource(
    'rustfs',
    'rustfs/rustfs',
    namespace='communication-agent',
    flags=['--version', '1.0.7', '-f', 'k8s/rustfs-values.yaml'],
    deps=['k8s/rustfs-values.yaml'],
    resource_deps=['rustfs-chart-repo', 'dev-storage-credentials'],
    port_forwards=[
        port_forward(9000, 9000, name='RustFS S3 API'),
        port_forward(9001, 9001, name='RustFS console'),
    ],
)

k8s_resource(
    'postgres',
    resource_deps=['dev-storage-credentials'],
    port_forwards=[
        port_forward(5432, 5432, name='PostgreSQL'),
    ],
)

local_resource(
    'pgque-schema',
    cmd='./scripts/install-pgque.sh',
    deps=['scripts/install-pgque.sh', 'third_party/pgque-v0.3.0-rc.2/pgque.sql'],
    resource_deps=['postgres'],
    allow_parallel=False,
)

k8s_resource(
    'aspire-dashboard',
    port_forwards=[
        port_forward(18888, 18888, name='Aspire dashboard'),
    ],
)

k8s_resource(
    'agent',
    resource_deps=['aspire-dashboard', 'rustfs', 'pgque-schema'],
    port_forwards=[
        port_forward(8002, 8002, name='Agent app'),
        port_forward(5680, 5680, name='PyCharm debugger'),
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
    resource_deps=['agent', 'postgres'],
    port_forwards=[
        port_forward(8000, 8000, name='API'),
        port_forward(5678, 5678, name='PyCharm debugger'),
    ],
)
