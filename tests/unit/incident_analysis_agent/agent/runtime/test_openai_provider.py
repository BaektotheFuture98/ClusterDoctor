"""OpenAI provider: 설정 검증과 두 호출 경로가 같은 endpoint로 보내는지."""
from types import SimpleNamespace

import pytest
from pydantic import ValidationError

from cluster_doctor.bootstrap.settings import Settings
from cluster_doctor.incident_analysis_agent.agent.runtime import litellm_client
from cluster_doctor.incident_orchestrator_agent.agent import chat_model

_BASE_URL = "http://llm.invalid:8000/v1"


@pytest.fixture(autouse=True)
def _no_openai_env(monkeypatch):
    # litellm이 import 때 repo .env를 환경변수로 올리므로 그 값이 Settings에 섞이지 않게 한다.
    for name in ("OPENAI_API_KEY", "OPENAI_MODEL", "OPENAI_BASE_URL", "LLM_PROVIDER"):
        monkeypatch.delenv(name, raising=False)


def _settings(**overrides):
    values = dict(
        _env_file=None,
        llm_provider="openai",
        openai_api_key="test-key",
        openai_model="test-model",
        clickhouse_url="jdbc:clickhouse://localhost:8123/default",
        es_host="localhost",
    )
    values.update(overrides)
    return Settings(**values)


def _response(text="ok"):
    message = SimpleNamespace(content=text)
    choice = SimpleNamespace(message=message, finish_reason="stop")
    return SimpleNamespace(choices=[choice], usage=None)


def test_settings_select_openai_values_without_base_url():
    settings = _settings()
    assert settings.llm_api_key == "test-key"
    assert settings.llm_model == "test-model"
    assert settings.llm_api_base is None


def test_settings_pass_base_url_when_given():
    assert _settings(openai_base_url=f" {_BASE_URL} ").llm_api_base == _BASE_URL


def test_settings_strip_openai_values_that_are_sent():
    settings = _settings(openai_api_key=" test-key\n", openai_model="test-model ")
    assert settings.llm_api_key == "test-key"
    assert settings.llm_model == "test-model"


@pytest.mark.parametrize("field", ["openai_api_key", "openai_model"])
def test_settings_require_openai_key_and_model(field):
    with pytest.raises(ValidationError, match=field):
        _settings(**{field: " "})


def test_other_providers_ignore_openai_base_url():
    settings = Settings(
        _env_file=None,
        llm_provider="nvidia_nim",
        nvidia_api_key="test-key",
        openai_base_url=_BASE_URL,
        clickhouse_url="jdbc:clickhouse://localhost:8123/default",
        es_host="localhost",
    )
    assert settings.llm_api_base is None


def test_complete_sends_openai_prefix_and_api_base(monkeypatch):
    calls = []
    monkeypatch.setattr(
        litellm_client.litellm,
        "completion",
        lambda **kwargs: calls.append(kwargs) or _response(),
    )

    text = litellm_client.complete(
        [{"role": "user", "content": "q"}],
        "openai",
        "test-model",
        "test-key",
        api_base=_BASE_URL,
    )

    assert text == "ok"
    assert calls[0]["model"] == "openai/test-model"
    assert calls[0]["api_base"] == _BASE_URL
    assert calls[0]["api_key"] == "test-key"


def test_complete_omits_api_base_when_not_given(monkeypatch):
    calls = []
    monkeypatch.setattr(
        litellm_client.litellm,
        "completion",
        lambda **kwargs: calls.append(kwargs) or _response(),
    )

    litellm_client.complete([{"role": "user", "content": "q"}], "openai", "m", "k")

    assert calls[0]["model"] == "openai/m"
    assert "api_base" not in calls[0]


def test_tool_calling_is_verified_for_registered_openai_model(caplog):
    # openai 모델은 레지스트리에 prefix 없이 등재돼 있다. 직접 키를 찾으면 미확인 경고로 빠진다.
    chat_model.require_tool_calling("openai", "gpt-4o")
    assert chat_model._UNVERIFIED_WARNING not in caplog.text


@pytest.mark.parametrize("model", ["gpt-6-luna", "no-such-model"])
def test_unregistered_openai_model_only_warns(model, caplog):
    # get_model_info는 미등재 모델에도 기능이 빈 정보를 돌려줄 때가 있다. 그것을 "미지원"으로 읽으면 새 모델을 막는다.
    chat_model.require_tool_calling("openai", model)
    assert chat_model._UNVERIFIED_WARNING in caplog.text


def test_exact_registry_entry_is_checked_even_if_lookup_resolves_elsewhere(monkeypatch):
    # model_id 그대로 등재된 모델은 get_model_info 결과와 무관하게 지원 여부를 본다.
    monkeypatch.setitem(chat_model.litellm.model_cost, "nvidia_nim/no-tools", {})
    monkeypatch.setattr(chat_model.litellm, "get_model_info", lambda **kw: {"key": "unregistered"})
    monkeypatch.setattr(chat_model.litellm, "supports_function_calling", lambda **kw: False)
    with pytest.raises(chat_model.ConfigurationError):
        chat_model.require_tool_calling("nvidia_nim", "no-tools")


def test_openai_model_without_tool_calling_is_rejected():
    with pytest.raises(chat_model.ConfigurationError):
        chat_model.require_tool_calling("openai", "text-embedding-3-small")


def test_chat_model_uses_same_endpoint():
    model = chat_model.build_chat_model(
        provider="openai",
        model="test-model",
        api_key="test-key",
        api_base=_BASE_URL,
    )
    assert model.model == "openai/test-model"
    assert model.api_base == _BASE_URL
    assert model.max_retries == 0
    assert model.model_kwargs == {"num_retries": 0}
