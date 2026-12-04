"""SQL shared by dispatch, retry selection and the console's current-job projection."""


def prerequisite_satisfied(alias: str) -> str:
    """First coding waits for its own initialization result to be successfully applied."""
    return (
        f"({alias}.source_key IS DISTINCT FROM 'coding' OR EXISTS (SELECT 1 FROM jobs prerequisite"
        f" WHERE prerequisite.id={alias}.source_job_id AND prerequisite.kind='initial'"
        " AND prerequisite.state='done' AND prerequisite.result_applied_at IS NOT NULL"
        " AND prerequisite.result_payload->'terminal'->'result'->>'kind'='workspace_init'))"
    )
