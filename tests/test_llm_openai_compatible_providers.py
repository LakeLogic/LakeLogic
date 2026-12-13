"""OpenAI-compatible model providers (xAI Grok, DeepSeek, Mistral, Groq, Azure AI Foundry,
Databricks, Ollama, ...), the contract's retries, and its fallback model.

Clients are faked: no network, no keys. Added 2026-12-11: before this, only openai, azure_openai,
anthropic, google and bedrock could extract, and ``retry`` / ``fallback_provider`` were declared in
the contract but never read.
"""

from types import SimpleNamespace

import pytest

from lakelogic.core.models import ExtractionConfig
from lakelogic.engines import llm


def _cfg(provider, model="m", **extra):
    return ExtractionConfig(provider=provider, model=model, prompt_template="p", response_format="json", **extra)


def _clear_keys(monkeypatch):
    for _, key in llm.OPENAI_COMPATIBLE.values():
        if key:
            monkeypatch.delenv(key, raising=False)
    monkeypatch.delenv("DATABRICKS_HOST", raising=False)


# ── Which API each provider reaches ───────────────────────────────────────────


@pytest.mark.parametrize(
    "provider,base",
    [
        ("xai", "https://api.x.ai/v1"),
        ("deepseek", "https://api.deepseek.com/v1"),
        ("qwen", "https://dashscope-intl.aliyuncs.com/compatible-mode/v1"),
        ("mistral", "https://api.mistral.ai/v1"),
        ("groq", "https://api.groq.com/openai/v1"),
        ("openrouter", "https://openrouter.ai/api/v1"),
    ],
)
def test_each_provider_reaches_its_own_api_with_its_own_key(monkeypatch, provider, base):
    _clear_keys(monkeypatch)
    monkeypatch.setenv(llm.OPENAI_COMPATIBLE[provider][1], "k")
    client = llm._init_openai_compatible(_cfg(provider, "some-model"))
    assert str(client.base_url).rstrip("/") == base
    assert client.api_key == "k"


def test_a_missing_key_is_named_not_sent_elsewhere(monkeypatch):
    _clear_keys(monkeypatch)
    with pytest.raises(ValueError, match="XAI_API_KEY"):
        llm._init_openai_compatible(_cfg("xai", "grok-4.3"))


def test_auto_model_is_refused(monkeypatch):
    _clear_keys(monkeypatch)
    monkeypatch.setenv("XAI_API_KEY", "k")
    with pytest.raises(ValueError, match="explicit model"):
        llm._init_openai_compatible(_cfg("xai", "auto"))


def test_contract_can_name_another_key_variable(monkeypatch):
    _clear_keys(monkeypatch)
    monkeypatch.setenv("TEAM_GROK_KEY", "team")
    client = llm._init_openai_compatible(_cfg("xai", "grok-4.3", api_key_env="TEAM_GROK_KEY"))
    assert client.api_key == "team"


@pytest.mark.parametrize(
    "endpoint",
    [
        "https://res.services.ai.azure.com",
        "https://res.services.ai.azure.com/",
        "https://res.services.ai.azure.com/models",
        "https://res.services.ai.azure.com/openai/v1",
        "https://res.services.ai.azure.com/openai/v1/chat/completions",
    ],
)
def test_foundry_endpoint_becomes_its_v1_api(endpoint):
    assert llm._compatible_base_url("azure_ai_foundry", endpoint) == "https://res.services.ai.azure.com/openai/v1"


def test_foundry_needs_an_endpoint(monkeypatch):
    _clear_keys(monkeypatch)
    monkeypatch.setenv("AZURE_AI_API_KEY", "k")
    with pytest.raises(ValueError, match="endpoint"):
        llm._init_openai_compatible(_cfg("azure_ai_foundry", "DeepSeek-R1"))


def test_databricks_uses_the_workspace_serving_endpoints(monkeypatch):
    _clear_keys(monkeypatch)
    monkeypatch.setenv("DATABRICKS_TOKEN", "t")
    monkeypatch.setenv("DATABRICKS_HOST", "https://adb-1.azuredatabricks.net")
    client = llm._init_openai_compatible(_cfg("databricks", "databricks-claude-sonnet"))
    assert str(client.base_url).rstrip("/") == "https://adb-1.azuredatabricks.net/serving-endpoints"


def test_ollama_needs_no_key(monkeypatch):
    _clear_keys(monkeypatch)
    client = llm._init_openai_compatible(_cfg("ollama", "llama3.2"))
    assert str(client.base_url).rstrip("/") == "http://localhost:11434/v1"


def test_generic_compatible_needs_endpoint_and_key(monkeypatch):
    _clear_keys(monkeypatch)
    monkeypatch.setenv("OPENAI_COMPATIBLE_API_KEY", "k")
    with pytest.raises(ValueError, match="endpoint"):
        llm._init_openai_compatible(_cfg("openai_compatible", "m"))
    client = llm._init_openai_compatible(_cfg("openai_compatible", "m", endpoint="https://gw.example.com/v1"))
    assert str(client.base_url).rstrip("/") == "https://gw.example.com/v1"


def test_every_provider_is_a_model_provider_and_listed():
    names = llm.supported_providers()
    for provider in llm.OPENAI_COMPATIBLE:
        assert provider in llm.MODEL_EXTRACT_PROVIDERS
        assert provider in names
    assert "document" in names and "regex" in names


# ── The request ───────────────────────────────────────────────────────────────


class _Chat:
    def __init__(self, reply='{"total": "132.01"}', fail=None, refuse_json_mode=False):
        self.calls, self.fail, self.reply, self.refuse = [], list(fail or []), reply, refuse_json_mode
        self.chat = SimpleNamespace(completions=SimpleNamespace(create=self._create))

    def _create(self, **kwargs):
        self.calls.append(kwargs)
        if self.fail:
            raise self.fail.pop(0)
        if self.refuse and "response_format" in kwargs:
            raise RuntimeError("response_format is not supported by this model")
        return SimpleNamespace(
            model="grok-4.3",
            choices=[SimpleNamespace(message=SimpleNamespace(content=self.reply))],
            usage=SimpleNamespace(prompt_tokens=10, completion_tokens=5),
        )


def test_grok_extraction_records_its_provider_and_model():
    out = llm._PROVIDER_EXTRACT["xai"](_Chat(), _cfg("xai", "grok-4.3"), "text")
    assert out["total"] == "132.01"
    assert out["_lakelogic_llm_provider"] == "xai"
    assert out["_lakelogic_llm_model"] == "grok-4.3"
    assert out["_lakelogic_llm_token_input"] == 10


def test_fenced_json_reply_is_read():
    out = llm._PROVIDER_EXTRACT["deepseek"](
        _Chat(reply='```json\n{"a": 1}\n```'), _cfg("deepseek", "deepseek-chat"), "t"
    )
    assert out["a"] == 1


def test_provider_without_json_mode_is_asked_in_the_prompt():
    chat = _Chat(refuse_json_mode=True)
    out = llm._PROVIDER_EXTRACT["perplexity"](chat, _cfg("perplexity", "sonar"), "t")
    assert out["total"] == "132.01"
    assert "response_format" not in chat.calls[-1]
    assert "JSON object" in chat.calls[-1]["messages"][-1]["content"]


def test_unknown_price_is_not_reported_as_free():
    out = llm._PROVIDER_EXTRACT["xai"](_Chat(), _cfg("xai", "grok-4.3"), "t")
    assert out["_lakelogic_llm_cost_usd"] is None


def test_contract_price_gives_a_cost():
    cfg = _cfg("xai", "grok-4.3", input_price_per_million=2.0, output_price_per_million=10.0)
    out = llm._PROVIDER_EXTRACT["xai"](_Chat(), cfg, "t")
    assert out["_lakelogic_llm_cost_usd"] == pytest.approx(10 / 1e6 * 2 + 5 / 1e6 * 10)


# ── Retries ───────────────────────────────────────────────────────────────────


class _Status(Exception):
    def __init__(self, status):
        super().__init__(f"status {status}")
        self.status_code = status


def test_transient_errors_are_retried(monkeypatch):
    monkeypatch.setattr(llm.time, "sleep", lambda s: None)
    chat = _Chat(fail=[_Status(429), _Status(503)])
    cfg = _cfg("xai", "grok-4.3", retry={"max_attempts": 3, "initial_delay": 0})
    out = llm._call_model(cfg, "t", client=chat)
    assert out["total"] == "132.01"
    assert len(chat.calls) == 3


def test_a_bad_request_is_not_retried(monkeypatch):
    monkeypatch.setattr(llm.time, "sleep", lambda s: None)
    chat = _Chat(fail=[_Status(401)])
    with pytest.raises(_Status):
        llm._call_model(_cfg("xai", "grok-4.3", retry={"max_attempts": 3}), "t", client=chat)
    assert len(chat.calls) == 1


def test_retries_stop_at_max_attempts(monkeypatch):
    waits = []
    monkeypatch.setattr(llm.time, "sleep", waits.append)
    chat = _Chat(fail=[_Status(500)] * 5)
    with pytest.raises(_Status):
        llm._call_model(_cfg("xai", "grok-4.3", retry={"max_attempts": 3, "initial_delay": 1}), "t", client=chat)
    assert len(chat.calls) == 3
    assert waits == [1.0, 2.0]


# ── Fallback ──────────────────────────────────────────────────────────────────


def test_fallback_model_answers_when_the_primary_fails(monkeypatch):
    monkeypatch.setattr(llm.time, "sleep", lambda s: None)
    _clear_keys(monkeypatch)
    monkeypatch.setenv("DEEPSEEK_API_KEY", "k")
    backup = _Chat()
    monkeypatch.setitem(llm._PROVIDER_INIT, "deepseek", lambda cfg: backup)
    cfg = _cfg(
        "xai", "grok-4.3", retry={"max_attempts": 1}, fallback_provider="deepseek", fallback_model="deepseek-chat"
    )
    out = llm._call_model(cfg, "t", client=_Chat(fail=[_Status(503)]))
    assert out["_lakelogic_llm_provider"] == "deepseek"
    assert "xai/grok-4.3" in out["_lakelogic_llm_fallback_reason"]
    assert backup.calls[0]["model"] == "deepseek-chat"


def test_fallback_does_not_inherit_the_primary_endpoint():
    cfg = _cfg(
        "azure_ai_foundry",
        "DeepSeek-R1",
        endpoint="https://res.services.ai.azure.com",
        fallback_provider="xai",
        fallback_model="grok-4.3",
    )
    fb = llm._fallback_config(cfg)
    assert fb.provider == "xai" and fb.model == "grok-4.3"
    assert llm._extra(fb, "endpoint") is None


def test_fallback_takes_its_own_endpoint():
    cfg = _cfg(
        "xai",
        "grok-4.3",
        fallback_provider="openai_compatible",
        fallback_model="m",
        fallback_endpoint="https://gw.example.com/v1",
    )
    assert llm._extra(llm._fallback_config(cfg), "endpoint") == "https://gw.example.com/v1"


def test_no_fallback_raises_the_original_error(monkeypatch):
    monkeypatch.setattr(llm.time, "sleep", lambda s: None)
    with pytest.raises(_Status):
        llm._call_model(_cfg("xai", "grok-4.3", retry={"max_attempts": 1}), "t", client=_Chat(fail=[_Status(503)]))


def test_unknown_provider_lists_what_is_supported():
    with pytest.raises(ValueError, match="xai"):
        llm.extract_row({"text": "x"}, _cfg("nope", "m"))


def test_qwen_token_plan_endpoint_replaces_the_default(monkeypatch):
    _clear_keys(monkeypatch)
    monkeypatch.setenv("DASHSCOPE_API_KEY", "k")
    client = llm._init_openai_compatible(
        _cfg("qwen", "qwen-plus", endpoint="https://example.qwen.ai/compatible-mode/v1")
    )
    assert str(client.base_url).rstrip("/") == "https://example.qwen.ai/compatible-mode/v1"


# ── E1: one catalogue, Vertex AI and Hugging Face ─────────────────────────────


def test_catalogue_is_exactly_what_extract_row_accepts():
    ids = [p["id"] for p in llm.provider_catalogue()]
    assert len(ids) == len(set(ids))
    assert set(ids) == set(llm.supported_providers())
    for p in llm.provider_catalogue():
        assert p["kind"] in ("model", "reader")
        assert (p["kind"] == "model") == (p["id"] in llm.MODEL_EXTRACT_PROVIDERS)


def test_catalogue_names_each_models_key_variable():
    cat = {p["id"]: p for p in llm.provider_catalogue()}
    assert cat["xai"]["key_env"] == "XAI_API_KEY"
    assert cat["qwen"]["key_env"] == "DASHSCOPE_API_KEY"
    assert cat["bedrock"]["key_env"] is None and cat["bedrock"]["needs"] == ["region"]
    assert cat["ollama"]["self_hosted"] is True
    assert cat["document"]["kind"] == "reader"


def test_huggingface_uses_the_inference_router(monkeypatch):
    _clear_keys(monkeypatch)
    monkeypatch.delenv("HF_TOKEN", raising=False)
    monkeypatch.setenv("HF_TOKEN", "hf")
    client = llm._init_openai_compatible(_cfg("huggingface", "meta-llama/Llama-3.3-70B-Instruct"))
    assert str(client.base_url).rstrip("/") == "https://router.huggingface.co/v1"
    assert client.api_key == "hf"


@pytest.mark.parametrize(
    "location,host",
    [
        ("eu", "aiplatform.eu.rep.googleapis.com"),
        ("us", "aiplatform.us.rep.googleapis.com"),
        ("europe-west2", "europe-west2-aiplatform.googleapis.com"),
    ],
)
def test_vertex_base_url(location, host):
    assert llm._vertex_base_url("p1", location) == (
        f"https://{host}/v1/projects/p1/locations/{location}/endpoints/openapi"
    )


def test_vertex_signs_in_with_the_jobs_google_identity(monkeypatch):
    import sys
    import types

    class _Creds:
        token = "tok"

        def refresh(self, request):
            self.refreshed = True

    auth = types.ModuleType("google.auth")
    auth.default = lambda scopes=None: (_Creds(), "proj-from-adc")
    transport = types.ModuleType("google.auth.transport")
    requests_mod = types.ModuleType("google.auth.transport.requests")
    requests_mod.Request = lambda: None
    oauth2 = types.ModuleType("google.oauth2")
    oauth2.service_account = types.SimpleNamespace()
    monkeypatch.setitem(sys.modules, "google.auth", auth)
    monkeypatch.setitem(sys.modules, "google.auth.transport", transport)
    monkeypatch.setitem(sys.modules, "google.auth.transport.requests", requests_mod)
    monkeypatch.setitem(sys.modules, "google.oauth2", oauth2)
    monkeypatch.delenv("VERTEX_AI_SERVICE_ACCOUNT", raising=False)
    monkeypatch.delenv("GOOGLE_CLOUD_PROJECT", raising=False)
    monkeypatch.delenv("GOOGLE_CLOUD_LOCATION", raising=False)
    client = llm._init_vertex_ai(_cfg("vertex_ai", "google/gemini-2.5-flash"))
    assert client.api_key == "tok"
    assert "projects/proj-from-adc/locations/eu" in str(client.base_url)


def test_vertex_extraction_records_its_provider():
    out = llm._PROVIDER_EXTRACT["vertex_ai"](_Chat(), _cfg("vertex_ai", "google/gemini-2.5-flash"), "t")
    assert out["_lakelogic_llm_provider"] == "vertex_ai"


def test_catalogue_says_which_settings_each_model_reads():
    cat = {p["id"]: p for p in llm.provider_catalogue()}
    assert cat["openai"]["accepts"] == ["endpoint"]
    assert cat["bedrock"]["accepts"] == ["region"]
    assert cat["vertex_ai"]["accepts"] == ["project", "region"]
    assert cat["qwen"]["accepts"] == ["endpoint", "api_key_env"]
    for p in cat.values():
        assert set(p.get("needs", [])) <= set(p.get("accepts", p.get("needs", [])))
