"""Create one independent Flow from a successfully settled requirements summary."""

from pydantic import ValidationError

from app.contracts.protocol.inference import InferenceResult
from app.contracts.protocol.tools import CreateFlow
from app.controler.workflow.service import ControlService
from app.domain.models import Job
from app.persistence.database import Database
from app.persistence.forks import ForkMetadata, ForkStore


def complete_fork(tx: Database, job: Job) -> None:
    """Record creation or a safe terminal error in the inference settlement transaction."""
    output = InferenceResult.model_validate(job.result_payload).output
    assert output is not None
    metadata = ForkMetadata.model_validate(job.payload)
    source = metadata.source
    store = ForkStore(tx)
    try:
        command = CreateFlow(task_content=output.text)
    except ValidationError:
        metadata.error = "invalid_fork_requirements"
    else:
        if store.source(source.binding.flow_id) != source:
            metadata.error = "fork_source_changed"
        else:
            created = ControlService(database=tx).create_flow(
                source.binding.repository, None, source.installation_id,
                base_branch=source.base_branch, base_sha=metadata.base_sha, task_content=command.task_content,
            )
            if created is None:
                metadata.error = "flow_conflict"
            else:
                metadata.created_flow_id = created.id
    store.save(job.id, metadata)
