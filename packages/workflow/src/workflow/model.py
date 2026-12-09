from dataclasses import dataclass


@dataclass
class AnalyseRequest:
    request_id: str
    aggregate_id: str

    def __str__(self):
        return f"AnalyseRequest(request_id={self.request_id}, aggregate_id={self.aggregate_id})"


@dataclass
class AnalyseResult:
    processed: bool

    def __str__(self):
        return f"AnalyseResult(processed={self.processed})"
