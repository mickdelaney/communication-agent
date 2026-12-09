# Communication Agent

## Setup 

```bash
uv sync --all-packages
```

## Running 

### Run with auto reload on source changes

```bash
dapr run --run-file dapr.yaml --resources-path ./dapr/resources
```

The project-local resources directory keeps this app's Dapr run isolated from
components in `~/.dapr/components` (for example, a Redis component that requires
a local Redis server).
