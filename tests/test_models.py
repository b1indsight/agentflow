from app.domain.models import CodingOutput


def test_initial_codex_result_has_a_strict_required_schema() -> None:
    schema = CodingOutput.model_json_schema()

    assert set(schema["required"]) == {"summary", "addressed", "deferred"}
    assert schema["additionalProperties"] is False
