"""OpenAI 호환 provider: 설정 검증과 두 호출 경로가 같은 endpoint로 보내는지."""
from types import SimpleNamespace

import pytest
from pydantic import ValidationError

from cluster_doctor.bootstrap.settings import Settings
from cluster_doctor.incident_analysis_agent.agent.runtime import litellm_client
from cluster_doctor.incident_orchestrator_agent.agent import chat_model

_BASE_URL = "http://llm.invalid:8000/v1"


def _settings(**overrides):
    values = dict(
        _env_file=None,
        llm_provider="openai_compatible",
        openai_compatible_api_key="test-key",
        openai_compatible_model="served-model",
        openai_compatible_base_url=_BASE_URL,
        clickhouse_url="jdbc:clickhouse://localhost:8123/default",
        es_host="localhost",
    )
    values.update(overrides)
    return Settings(**values)


def _response(text="ok"):
    message = SimpleNamespace(content=text)
    choice = SimpleNamespace(message=message, finish_reason="stop")
    return SimpleNamespace(choices=[choice], usage=None)


def test_settings_select_openai_compatible_values():
    settings = _settings()
    assert settings.llm_api_key == "test-key"
    assert settings.llm_model == "served-model"
    assert settings.llm_api_base == _BASE_URL


@pytest.mark.parametrize(
    "field",
    ["openai_compatible_api_key", "openai_compatible_model", "openai_compatible_base_url"],
)
def test_settings_require_every_openai_compatible_value(field):
    with pytest.raises(ValidationError, match=field):
        _settings(**{field: " "})


def test_other_providers_have_no_api_base():
    settings = Settings(
        _env_file=None,
        llm_provider="nvidia_nim",
        nvidia_api_key="test-key",
        clickhouse_url="jdbc:clickhouse://localhost:8123/default",
        es_host="localhost",
    )
    assert settings.llm_api_base is None


def test_complete_sends_openai_prefix_and_api_base(monkeypatch):
    calls = []

    def fake_completion(**kwargs):
        calls.append(kwargs)
        return _response()

    monkeypatch.setattr(litellm_client.litellm, "completion", fake_completion)

    text = litellm_client.complete(
        [{"role": "user", "content": "q"}],
        "openai_compatible",
        "served-model",
        "test-key",
        api_base=_BASE_URL,
    )

    assert text == "ok"
    assert calls[0]["model"] == "openai/served-model"
    assert calls[0]["api_base"] == _BASE_URL
    assert calls[0]["api_key"] == "test-key"


def test_complete_omits_api_base_when_not_given(monkeypatch):
    calls = []
    monkeypatch.setattr(
        litellm_client.litellm,
        "completion",
        lambda **kwargs: calls.append(kwargs) or _response(),
    )

    litellm_client.complete([{"role": "user", "content": "q"}], "nvidia_nim", "m", "k")

    assert "api_base" not in calls[0]


def test_chat_model_uses_same_endpoint():
    model = chat_model.build_chat_model(
        provider="openai_compatible",
        model="served-model",
        api_key="test-key",
        api_base=_BASE_URL,
    )
    assert model.model == "openai/served-model"
    assert model.api_base == _BASE_URL
    assert model.max_retries == 0
    assert model.model_kwargs == {"num_retries": 0}
