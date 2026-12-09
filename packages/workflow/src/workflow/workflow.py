import json
from datetime import timedelta

from dapr.clients import DaprClient
from dapr.conf import settings
from dapr.ext.workflow import (
    DaprWorkflowContext,
    WorkflowActivityContext,
    WorkflowRuntime,
    when_any,
)
from .model import AnalyseRequest, AnalyseResult

store_name = "statestore"

wfr = WorkflowRuntime()

@wfr.workflow(name="communication_processing_workflow") # type: ignore
def communication_processing_workflow(ctx: DaprWorkflowContext, aggregate_id: str):
    request_id = ctx.instance_id

    request = AnalyseRequest(request_id=request_id, aggregate_id=aggregate_id)

    yield ctx.call_activity(analyse, input=request)

    return AnalyseResult(processed=True)

@wfr.activity(name="analyse") # type: ignore
def analyse(ctx: WorkflowActivityContext, input: AnalyseRequest):
    """Defines Notify Activity. This is used by the workflow to send out a notification"""
    print(input.aggregate_id, flush=True)
