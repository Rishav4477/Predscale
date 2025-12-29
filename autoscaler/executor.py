from dataclasses import dataclass


@dataclass
class ExecutionResult:
    success: bool
    message: str


class ScaleExecutor:
    """
    For now this is a stub.
    Later, this will call the Kubernetes API to patch Deployment replicas.
    """

    def apply_scale(self, service: str, target_replicas: int) -> ExecutionResult:
        # STUB: just print what would happen
        msg = f"[EXECUTOR] Would scale service={service} to replicas={target_replicas}"
        print(msg)
        return ExecutionResult(success=True, message=msg)
