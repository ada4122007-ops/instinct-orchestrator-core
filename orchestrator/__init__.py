"""P2 orchestrator package: autonomous execution above the P1 TaskCore."""
from .orchestrator import (Orchestrator, SubmitResult, TickReport, OrchestratorError,
                           OwnershipError)
from . import models, policy, store, registry, scheduler, verification, workers, modelclient
from .modelclient import (ModelClient, MockModelClient, GeminiModelClient, ModelError,
                          ModelAuthError, ModelAPIError, ModelTimeout, MalformedModelOutput)
from .agent import ModelWorker
from .models import (TaskSpec, WorkerSpec, RunOutcome, VerificationResult, SpecError,
                     DependencyCycle, MissingDependency)
from .store import OrchestrationStore, StoreError, FencingError
from .registry import WorkerRegistry, RegistryError
from .scheduler import Scheduler, Eligibility
from .verification import (VerificationEngine, VerificationContext, AcceptVerifier,
                           SchemaVerifier, CallableVerifier, CommandVerifier)
from .workers import Runner, ThreadRunner, ProcessRunner, ScriptedRunner, AttemptContext, WorkerTask
from .policy import RetryPolicy, Decision

__all__ = [
    "Orchestrator", "SubmitResult", "TickReport", "OrchestratorError",
    "OwnershipError",
    "TaskSpec", "WorkerSpec", "RunOutcome", "VerificationResult", "SpecError",
    "DependencyCycle", "MissingDependency", "OrchestrationStore", "StoreError", "FencingError",
    "WorkerRegistry",
    "RegistryError", "Scheduler", "Eligibility", "VerificationEngine",
    "VerificationContext", "AcceptVerifier", "SchemaVerifier", "CallableVerifier",
    "CommandVerifier", "Runner", "ThreadRunner", "ProcessRunner", "ScriptedRunner",
    "AttemptContext", "WorkerTask", "RetryPolicy", "Decision",
    "ModelClient", "MockModelClient", "GeminiModelClient", "ModelError",
    "ModelAuthError", "ModelAPIError", "ModelTimeout", "MalformedModelOutput",
    "ModelWorker",
    "models", "policy", "store", "registry", "scheduler", "verification", "workers",
    "modelclient",
]
