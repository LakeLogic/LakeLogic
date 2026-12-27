"""
lakelogic.engines.llm
----------------------
Engine adapter for unstructured data processing via LLM extraction.

Processes raw text, PDFs, images, audio, and video through LLM providers
(cloud or local), governed by the same YAML data contract used for
structured data.

Supported providers::

    provider: openai          # GPT-4o, GPT-4o-mini
    provider: anthropic       # Claude 3.5 Sonnet, Haiku
    provider: azure_openai    # Azure-hosted OpenAI
    provider: google          # Gemini 2.0 Flash, Gemini Pro
    provider: bedrock         # Amazon Bedrock via Converse (Claude, Nova, Llama, Mistral, DeepSeek)
    provider: xai             # xAI Grok
    provider: deepseek        # DeepSeek
    provider: qwen            # Alibaba Qwen (DashScope / QwenCloud)
    provider: mistral         # Mistral La Plateforme
    provider: groq | together | fireworks | openrouter | perplexity | cerebras | nvidia
    provider: azure_ai_foundry   # any model deployed in Azure AI Foundry (endpoint)
    provider: databricks      # Databricks Model Serving (endpoint = workspace host)
    provider: ollama          # a local Ollama server (no key)
    provider: openai_compatible  # any OpenAI-compatible API (endpoint + api_key_env)
    provider: local           # Direct HuggingFace transformers
    provider: unstructured    # Document parsing (PDF, DOCX, HTML)
    provider: spacy           # NER + text classification (local, fast)
    provider: pdfplumber      # PDF table extraction (pure Python)
    provider: easyocr         # Image OCR via PyTorch

Usage — LLM with prompting::

    from lakelogic import DataContract, DataProcessor
    contract = DataContract.from_yaml("contracts/support_tickets.yaml")
    result = DataProcessor.run(contract, df)

Usage — PDF table extraction (pdfplumber)::

    from lakelogic.engines.llm import extract_file
    from lakelogic.core.models import ExtractionConfig
    import yaml

    config = ExtractionConfig(**yaml.safe_load('''
      provider: pdfplumber
      output_schema:
        - name: description
          type: string
        - name: hours
          type: integer
        - name: amount
          type: string
    '''))
    rows = extract_file("invoice.pdf", config)  # list of dicts

Usage — Image OCR (easyocr)::

    config = ExtractionConfig(**yaml.safe_load('''
      provider: easyocr
      output_schema:
        - name: full_text
          type: string
          extraction_task: all
    '''))
    rows = extract_file("receipt.png", config)

Usage — NER + classification (spacy)::

    result = extract_row(
        {"text": "Sarah Chen from Microsoft called about billing."},
        ExtractionConfig(**yaml.safe_load('''
          provider: spacy
          text_column: text
          output_schema:
            - name: persons
              type: string
              extraction_task: ner
            - name: organizations
              type: string
              extraction_task: ner
              extraction_examples: [ORG]
            - name: sentiment
              type: string
              extraction_task: sentiment
        ''')),
    )
"""

from __future__ import annotations

import hashlib
import json
import re
import time
from typing import Any, Dict, List, Optional, Tuple

from loguru import logger

from lakelogic.core.document_batch import LIMIT_REACHED, ModelBudget, in_order
from lakelogic.core.models import DataContract, ExtractionConfig

# ── Provider Clients ──────────────────────────────────────────────────────────


#: Credentials come from the RUNNING environment (the customer's platform secrets or IAM
#: role), never from the contract: a contract is committed to a repository.
#:   openai        OPENAI_API_KEY
#:   anthropic     ANTHROPIC_API_KEY
#:   azure_openai  AZURE_OPENAI_API_KEY + endpoint (contract ``endpoint`` or AZURE_OPENAI_ENDPOINT);
#:                 ``model`` is the DEPLOYMENT name
#:   google        GOOGLE_API_KEY (or GEMINI_API_KEY)
#:   bedrock       the AWS identity the job runs as (IAM role / profile / env keys); region from
#:                 the contract ``region``, else AWS_REGION / AWS_DEFAULT_REGION
#:   OpenAI-compatible providers (``OPENAI_COMPATIBLE``): each its own key variable; a
#:                 contract may name another with ``api_key_env`` and move the API with
#:                 ``endpoint``
_INSTALL_HINT = "Install with: pip install lakelogic[ai]"


def _extra(config: ExtractionConfig, name: str) -> Optional[str]:
    """A provider setting the contract may carry beside the OLC fields (``endpoint``, ``region``)."""
    value = getattr(config, name, None)
    if value is None and getattr(config, "model_extra", None):
        value = config.model_extra.get(name)
    return str(value) if value not in (None, "") else None


def _require_model(config: ExtractionConfig, provider: str, what: str = "model") -> str:
    model = (config.model or "").strip()
    if not model or model == "auto":
        raise ValueError(f"provider={provider!r} needs an explicit {what} in extraction.model, not 'auto'")
    return model


def _init_openai(config: ExtractionConfig) -> Any:
    """OpenAI; ``endpoint`` moves it (a proxy or gateway), else the SDK's own default."""
    try:
        from openai import OpenAI
    except ImportError:
        raise ImportError(f"openai is required for provider='openai'. {_INSTALL_HINT}")
    endpoint = _extra(config, "endpoint")
    return OpenAI(base_url=endpoint) if endpoint else OpenAI()


#: Providers that speak the OpenAI chat-completions API: ``(base URL, key variable)``. The
#: base URL is None where it is the customer's own (``endpoint`` required); the key variable
#: is None where the server takes no key. One request path for all of them
#: (``_extract_openai``), so a fix to one reaches every one.
OPENAI_COMPATIBLE: Dict[str, tuple] = {
    "xai": ("https://api.x.ai/v1", "XAI_API_KEY"),
    "deepseek": ("https://api.deepseek.com/v1", "DEEPSEEK_API_KEY"),
    # Alibaba Qwen (Model Studio / QwenCloud). International region by default; a China-region
    # or Token Plan base URL goes in ``endpoint``.
    "qwen": ("https://dashscope-intl.aliyuncs.com/compatible-mode/v1", "DASHSCOPE_API_KEY"),
    "mistral": ("https://api.mistral.ai/v1", "MISTRAL_API_KEY"),
    "groq": ("https://api.groq.com/openai/v1", "GROQ_API_KEY"),
    "together": ("https://api.together.xyz/v1", "TOGETHER_API_KEY"),
    "fireworks": ("https://api.fireworks.ai/inference/v1", "FIREWORKS_API_KEY"),
    "openrouter": ("https://openrouter.ai/api/v1", "OPENROUTER_API_KEY"),
    "perplexity": ("https://api.perplexity.ai", "PERPLEXITY_API_KEY"),
    "cerebras": ("https://api.cerebras.ai/v1", "CEREBRAS_API_KEY"),
    "nvidia": ("https://integrate.api.nvidia.com/v1", "NVIDIA_API_KEY"),
    # Hugging Face Inference Providers: one OpenAI-compatible router for hosted open models.
    "huggingface": ("https://router.huggingface.co/v1", "HUGGINGFACE_API_KEY"),
    "ollama": ("http://localhost:11434/v1", None),
    "azure_ai_foundry": (None, "AZURE_AI_API_KEY"),
    "databricks": (None, "DATABRICKS_TOKEN"),
    "openai_compatible": (None, "OPENAI_COMPATIBLE_API_KEY"),
}


def _compatible_base_url(provider: str, endpoint: Optional[str]) -> Optional[str]:
    """The API base for an OpenAI-compatible provider, or None when it needs an ``endpoint``."""
    default = OPENAI_COMPATIBLE[provider][0]
    if not endpoint:
        return default
    base = endpoint.strip().rstrip("/")
    if base.endswith("/chat/completions"):
        base = base[: -len("/chat/completions")]
    if provider == "azure_ai_foundry" and not base.endswith("/openai/v1"):
        # A Foundry resource (``https://<res>.services.ai.azure.com``) serves every deployed
        # model - OpenAI, Llama, Mistral, DeepSeek, Grok - on its OpenAI-compatible v1 API.
        base = base[: -len("/models")] if base.endswith("/models") else base
        base = f"{base}/openai/v1"
    if provider == "databricks" and not base.endswith("/serving-endpoints"):
        base = f"{base}/serving-endpoints"  # the workspace host; ``model`` is the endpoint name
    return base


def _init_openai_compatible(config: ExtractionConfig) -> Any:
    """An OpenAI-compatible provider: its API base, its key from the environment, never the
    contract. Says which setting is missing instead of sending the request somewhere else."""
    import os

    provider = config.provider
    try:
        from openai import OpenAI
    except ImportError:
        raise ImportError(f"openai is required for provider={provider!r}. {_INSTALL_HINT}")
    _, key_env = OPENAI_COMPATIBLE[provider]
    key_env = _extra(config, "api_key_env") or key_env
    if provider == "databricks":
        endpoint = _extra(config, "endpoint") or os.environ.get("DATABRICKS_HOST")
    else:
        endpoint = _extra(config, "endpoint")
    base = _compatible_base_url(provider, endpoint)
    if not base:
        raise ValueError(f"provider={provider!r} needs its API address: set extraction.endpoint")
    key = os.environ.get(key_env) if key_env else None
    if not key and provider == "huggingface":
        key = os.environ.get("HF_TOKEN")
    if key_env and not key:
        raise ValueError(f"provider={provider!r} needs {key_env} in the environment")
    _require_model(config, provider)
    # The OpenAI SDK refuses an empty key; a keyless local server ignores this one.
    return OpenAI(api_key=key or "not-needed", base_url=base)


def _azure_base_url(endpoint: str) -> str:
    """The resource's OpenAI-compatible v1 base: ``https://<resource>.openai.azure.com/openai/v1``."""
    base = endpoint.strip().rstrip("/")
    for suffix in ("/chat/completions", "/openai/v1"):
        if base.endswith(suffix):
            base = base[: -len(suffix)]
    return f"{base}/openai/v1"


def _init_azure_openai(config: ExtractionConfig) -> Any:
    """Azure OpenAI through its v1 API on the customer's own resource.

    The plain ``OpenAI()`` client this used to build sent the Azure key to api.openai.com,
    which answers 401 — Azure extraction never worked (found 2026-11-04)."""
    import os

    try:
        from openai import OpenAI
    except ImportError:
        raise ImportError(f"openai is required for provider='azure_openai'. {_INSTALL_HINT}")
    endpoint = _extra(config, "endpoint") or os.environ.get("AZURE_OPENAI_ENDPOINT")
    key = os.environ.get("AZURE_OPENAI_API_KEY")
    if not endpoint:
        raise ValueError(
            "provider='azure_openai' needs the resource endpoint: set extraction.endpoint or AZURE_OPENAI_ENDPOINT"
        )
    if not key:
        raise ValueError("provider='azure_openai' needs AZURE_OPENAI_API_KEY in the environment")
    _require_model(config, "azure_openai", "deployment name")
    return OpenAI(api_key=key, base_url=_azure_base_url(endpoint))


def _init_anthropic(config: ExtractionConfig) -> Any:
    """Initialize Anthropic client."""
    try:
        from anthropic import Anthropic
    except ImportError:
        raise ImportError(f"anthropic is required for provider='anthropic'. {_INSTALL_HINT}")
    return Anthropic()


def _init_google(config: ExtractionConfig) -> Any:
    """Gemini through the ``google-genai`` SDK — the one ``lakelogic[ai]`` installs. The old
    ``google.generativeai`` import this used was never installed by that extra."""
    import os

    try:
        from google import genai
    except ImportError:
        raise ImportError(f"google-genai is required for provider='google'. {_INSTALL_HINT}")
    key = os.environ.get("GOOGLE_API_KEY") or os.environ.get("GEMINI_API_KEY")
    return genai.Client(api_key=key) if key else genai.Client()


def _init_bedrock(config: ExtractionConfig) -> Any:
    """Amazon Bedrock in the customer's own AWS account, authenticated as whatever identity the
    job runs under (IAM role on Glue/EMR/Databricks-on-AWS) — no key in the contract."""
    import os

    try:
        import boto3
    except ImportError:
        raise ImportError(f"boto3 is required for provider='bedrock'. {_INSTALL_HINT}")
    region = _extra(config, "region") or os.environ.get("AWS_REGION") or os.environ.get("AWS_DEFAULT_REGION")
    if not region:
        raise ValueError("provider='bedrock' needs a region: set extraction.region or AWS_REGION")
    _require_model(config, "bedrock", "model id")
    return boto3.client("bedrock-runtime", region_name=region)


#: Vertex AI location -> host. "eu" / "us" are the multi-region endpoints that keep processing
#: in that region; any other value is a single region (``europe-west2``).
_VERTEX_HOSTS = {
    "eu": "aiplatform.eu.rep.googleapis.com",
    "us": "aiplatform.us.rep.googleapis.com",
    "global": "aiplatform.googleapis.com",
}


def _vertex_base_url(project: str, location: str) -> str:
    """Vertex's OpenAI-compatible base for a project and location."""
    loc = (location or "eu").strip().strip("/") or "eu"
    host = _VERTEX_HOSTS.get(loc, f"{loc}-aiplatform.googleapis.com")
    return f"https://{host}/v1/projects/{project}/locations/{loc}/endpoints/openapi"


def _init_vertex_ai(config: ExtractionConfig) -> Any:
    """Gemini (and Model Garden models) on Vertex AI in the customer's own Google Cloud project,
    through Vertex's OpenAI-compatible endpoint. Signs in as whatever Google identity the job
    runs with (Application Default Credentials: the platform's service account, or
    GOOGLE_APPLICATION_CREDENTIALS) - or a service-account JSON in VERTEX_AI_SERVICE_ACCOUNT.
    ``project`` / ``region`` from the contract, else GOOGLE_CLOUD_PROJECT and location "eu".
    ``model`` is publisher/model, e.g. ``google/gemini-2.5-flash``."""
    import json as _json
    import os

    try:
        from openai import OpenAI
    except ImportError:
        raise ImportError(f"openai is required for provider='vertex_ai'. {_INSTALL_HINT}")
    try:
        from google.auth import default as _google_default
        from google.auth.transport.requests import Request as _GoogleRequest
        from google.oauth2 import service_account
    except ImportError:
        raise ImportError(f"google-auth is required for provider='vertex_ai'. {_INSTALL_HINT}")
    _require_model(config, "vertex_ai", "model (publisher/model)")
    scopes = ["https://www.googleapis.com/auth/cloud-platform"]
    raw = os.environ.get("VERTEX_AI_SERVICE_ACCOUNT")
    if raw:
        info = _json.loads(raw)
        creds = service_account.Credentials.from_service_account_info(info, scopes=scopes)
        default_project = info.get("project_id")
    else:
        creds, default_project = _google_default(scopes=scopes)
    project = _extra(config, "project") or os.environ.get("GOOGLE_CLOUD_PROJECT") or default_project
    if not project:
        raise ValueError("provider='vertex_ai' needs a project: set extraction.project or GOOGLE_CLOUD_PROJECT")
    creds.refresh(_GoogleRequest())
    location = _extra(config, "region") or os.environ.get("GOOGLE_CLOUD_LOCATION") or "eu"
    return OpenAI(api_key=creds.token, base_url=_vertex_base_url(project, location))


_PROVIDER_INIT = {
    "vertex_ai": _init_vertex_ai,
    "openai": _init_openai,
    "anthropic": _init_anthropic,
    "azure_openai": _init_azure_openai,
    "google": _init_google,
    "bedrock": _init_bedrock,
    **{name: _init_openai_compatible for name in OPENAI_COMPATIBLE},
}


# ── Prompt Rendering ──────────────────────────────────────────────────────────


def _render_prompt(template: str, row: Dict[str, Any]) -> str:
    """
    Render a Jinja2 prompt template with row data.

    Parameters
    ----------
    template : str
        Jinja2 template string from ``extraction.prompt_template``.
    row : dict
        Row data (column_name → value).

    Returns
    -------
    str
        Rendered prompt.
    """
    try:
        from jinja2 import Template
    except ImportError:
        raise ImportError("jinja2 is required for prompt templates. Install with: pip install jinja2")
    return Template(template).render(**row)


#: Output tokens allowed when a document gives one row per item and the contract set no limit:
#: a long delivery note's items do not fit the one-row default, and a cut-off reply loses them all.
_LINE_ITEMS_MAX_TOKENS = 8000


def _line_items(config: ExtractionConfig) -> Optional[Tuple[List[str], str]]:
    """``(item fields, number column)`` when the contract asks for one row per ITEM::

        extraction:
          line_items:
            fields: [item_code, quantity]     # read once per item
            number_column: item_number        # 1, 2, 3... within the document (the default)

    Every other output field is read once and repeated on each of the document's rows. None when
    the contract does not ask: one row per document."""
    spec = getattr(config, "line_items", None)
    if not spec:
        return None
    if not isinstance(spec, dict):
        spec = spec.model_dump() if hasattr(spec, "model_dump") else {}
    fields = [str(f) for f in (spec.get("fields") or []) if str(f).strip()]
    if not fields:
        raise ValueError("extraction.line_items needs `fields`: the output fields each item repeats")
    number = str(spec.get("number_column") or "item_number")
    known = {f.name for f in config.output_schema}
    unknown = [f for f in fields if f not in known]
    if known and unknown:
        raise ValueError(f"extraction.line_items.fields names {', '.join(unknown)}, not in the output fields")
    return fields, number


#: How a model is told to write values. ``as_printed`` (a second reading, ``extraction.escalate``)
#: keeps them in the shape LakeLogic's own reader gives, so one column never holds both
#: "30/11/2026" and "2026-11-30" depending on who read the document.
_VALUES_NORMALISED = "Numbers and decimals as plain numbers without currency; dates as YYYY-MM-DD"
_VALUES_AS_PRINTED = (
    "Write each value exactly as the document prints it, without a currency. Give ONE value per field, "
    "never a list: when the document lists several items, take every item field from its FIRST item"
)


def _setting(config: Any, name: str) -> Any:
    """A setting of the contract's extraction block, declared or extra."""
    value = getattr(config, name, None)
    if value is None and getattr(config, "model_extra", None):
        value = config.model_extra.get(name)
    return value


class _DocumentPrompt(str):
    """A prompt with the document's pages as pictures (JPEG bytes), for a model that sees them.
    A plain prompt everywhere else: hashing, logging and text-only providers are unchanged."""

    pictures: Tuple[bytes, ...] = ()

    @classmethod
    def of(cls, text: str, pictures: Any) -> "_DocumentPrompt":
        out = cls(text)
        out.pictures = tuple(pictures)
        return out


def _b64(data: bytes) -> str:
    import base64

    return base64.b64encode(data).decode("ascii")


def _openai_content(prompt: str) -> Any:
    """The user turn: the text, or the text and each page's picture."""
    pictures = getattr(prompt, "pictures", ())
    if not pictures:
        return str(prompt)
    return [{"type": "text", "text": str(prompt)}] + [
        {"type": "image_url", "image_url": {"url": f"data:image/jpeg;base64,{_b64(p)}"}} for p in pictures
    ]


#: Pages sent as pictures, and the longest side of each in pixels: enough for small print, and
#: within every provider's limit on one request.
_MAX_PICTURES = 10
_PICTURE_SIDE = 2000


def document_pictures(file_path: str) -> List[bytes]:
    """The document's pages as JPEG pictures, when its text has to be SEEN: a photo, or a PDF
    with a page that has no text layer. ``[]`` for a document whose text reads directly (Word, a
    PDF with text): its text is complete, and costs a model far less than pictures. ``[]`` too when
    the file will not open as pictures: whatever text was read is still worth sending."""
    try:
        return _pages_as_pictures(file_path)
    except Exception as exc:  # noqa: BLE001 - a damaged file: its text stands, if there is any
        logger.warning(f"{file_path}: could not be made into pictures ({exc}); only its text is sent")
        return []


def _pages_as_pictures(file_path: str) -> List[bytes]:
    import io
    from pathlib import Path

    from lakelogic.core.text_extraction import IMAGE_SUFFIXES, PDF_LOCK

    suffix = Path(str(file_path)).suffix.lower()
    if suffix in IMAGE_SUFFIXES:
        from PIL import Image

        with Image.open(str(file_path)) as img:
            pages = [img.copy()]
    elif suffix == ".pdf":
        import pdfplumber

        with PDF_LOCK, pdfplumber.open(str(file_path)) as doc:
            if all((p.extract_text() or "").strip() for p in doc.pages):
                return []
            if len(doc.pages) > _MAX_PICTURES:
                logger.warning(
                    f"{file_path}: {len(doc.pages)} pages; only the first {_MAX_PICTURES} are sent as pictures"
                )
            pages = [p.to_image(resolution=200).original for p in doc.pages[:_MAX_PICTURES]]
    else:
        return []
    from PIL import ImageOps

    out = []
    for page in pages:
        page = (ImageOps.exif_transpose(page) or page).convert("RGB")
        page.thumbnail((_PICTURE_SIDE, _PICTURE_SIDE))
        buffer = io.BytesIO()
        page.save(buffer, format="JPEG", quality=88)
        out.append(buffer.getvalue())
    return out


def pack_pictures(pictures: List[bytes]) -> Optional[str]:
    """Pictures as one text value, for a frame that carries them beside the document's text."""
    return json.dumps([_b64(p) for p in pictures]) if pictures else None


def _unpack_pictures(value: str) -> List[bytes]:
    import base64

    return [base64.b64decode(p) for p in json.loads(value)]


def _sends_pictures(config: ExtractionConfig) -> bool:
    """Whether this reader is to see a scan or photo itself (``extraction.send``):

    * ``text`` (the default): LakeLogic's OCR text only;
    * ``auto``: the picture, when the provider's models read pictures; else the text;
    * ``picture``: always the picture."""
    send = str(_setting(config, "send") or "text").lower()
    if send not in ("text", "auto", "picture"):
        raise ValueError(f"extraction.send must be text, auto or picture, not {send!r}")
    if send == "auto":
        return bool((_PROVIDER_FACTS.get(config.provider) or {}).get("reads_images"))
    return send == "picture"


def _fields_prompt(config: ExtractionConfig, text: str) -> str:
    """The model's instruction when the contract gives no template: return these fields, by
    name and type, as one JSON object, from this text. Missing values are null, never guessed."""
    items = _line_items(config)
    item_fields = set(items[0]) if items else set()
    lines = []
    item_lines = []
    values = _VALUES_AS_PRINTED if _setting(config, "values_as_printed") else _VALUES_NORMALISED
    order = _date_order(config)
    if order and not _setting(config, "values_as_printed"):
        values += f". A date such as 02/11/2026 is printed {order.replace('_', ' ')}"
    for f in getattr(config, "output_schema", None) or []:
        name = getattr(f, "name", None) or (f.get("name") if isinstance(f, dict) else None)
        if not name or name == "file_path" or (items and name == items[1]):
            continue
        ftype = getattr(f, "type", None) or (f.get("type") if isinstance(f, dict) else None) or "string"
        desc = getattr(f, "description", None) or (f.get("description") if isinstance(f, dict) else None)
        (item_lines if name in item_fields else lines).append(f"- {name} ({ftype})" + (f": {desc}" if desc else ""))
    if items:
        return (
            "Extract the fields below from the document. Reply with one JSON object: the document "
            'fields as keys, and a key "line_items" holding a list with one object per item the '
            "document lists, in the order printed, every item included and none added. A document "
            f"that lists no items has an empty list. Use exactly the field names. {values}; "
            "a field the document does not state is null.\n\n"
            + ("Document fields:\n" + "\n".join(lines) + "\n\n" if lines else "")
            + "Fields of each item in line_items:\n"
            + "\n".join(item_lines)
            + f"\n\nDocument:\n{text}"
        )
    wanted = "\n".join(lines) if lines else "- every field the document states"
    return (
        "Extract these fields from the document below. Reply with one JSON object whose keys are "
        f"exactly the field names. {values}; a field the document does not state is null.\n\n"
        f"Fields:\n{wanted}\n\nDocument:\n{text}"
    )


def _first_item(value: Any) -> Any:
    """The first value of a list a second reading gave for a field that holds one value, as
    LakeLogic's own reader takes the first it finds. Kept whole, the list failed the type check and
    a good reading was thrown away (2026-12-12: a delivery note's product codes and quantities)."""
    while isinstance(value, list):
        value = value[0] if value else None
    return value


def _prompt_hash(template: str) -> str:
    """SHA-256 hash of the prompt template for lineage reproducibility."""
    # No template = the fields prompt (``_fields_prompt``); hash "" rather than crash on None.
    return hashlib.sha256((template or "").encode("utf-8")).hexdigest()[:16]


def _instruction_hash(config: ExtractionConfig) -> str:
    """The lineage hash of the instruction the model got: the contract's template, else the
    fields prompt WITHOUT the document — the same for every document a contract reads, and
    different when its fields change. Hashing the absent template gave every such contract
    one hash (e3b0c442…, the hash of ""), 2026-11-05."""
    instruction = config.prompt_template or _fields_prompt(config, "")
    # The system prompt is part of the instruction: leaving it out gave a contract whose system
    # prompt changed the same hash as before. A contract without one keeps the hash it had.
    if config.system_prompt:
        instruction = f"{config.system_prompt}\n\n{instruction}"
    return _prompt_hash(instruction)


# ── LLM Extraction ───────────────────────────────────────────────────────────


def _is_reasoning_model(model: Optional[str]) -> bool:
    """GPT-5 and o-series models take ``max_completion_tokens`` and only the default temperature."""
    name = (model or "").lower().rsplit("/", 1)[-1]
    return name.startswith("gpt-5") or bool(re.match(r"o\d", name))


def _reasoning_retry_kwargs(kwargs: Dict[str, Any], exc: Exception) -> Optional[Dict[str, Any]]:
    """The request re-shaped for a reasoning model, when the API refused ``max_tokens`` or
    ``temperature``; ``None`` when the error is anything else (or it was already re-shaped)."""
    text = str(exc).lower()
    if "max_tokens" not in kwargs and "temperature" not in kwargs:
        return None
    if not ("unsupported" in text or "not supported" in text or "does not support" in text):
        return None
    if "max_tokens" not in text and "temperature" not in text:
        return None
    retry = {k: v for k, v in kwargs.items() if k not in ("max_tokens", "temperature")}
    retry["max_completion_tokens"] = kwargs.get("max_tokens", kwargs.get("max_completion_tokens"))
    return retry


def _json_mode_retry_kwargs(kwargs: Dict[str, Any], exc: Exception) -> Optional[Dict[str, Any]]:
    """The request without JSON mode, when the provider refused ``response_format`` (some
    OpenAI-compatible servers do); the prompt then asks for JSON. None for any other error."""
    if "response_format" not in kwargs or "response_format" not in str(exc).lower():
        return None
    retry = {k: v for k, v in kwargs.items() if k != "response_format"}
    messages = list(retry.get("messages") or [])
    if messages:
        last = dict(messages[-1])
        ask = "Reply with a single JSON object and nothing else."
        content = last.get("content", "")
        last["content"] = (
            content + [{"type": "text", "text": ask}] if isinstance(content, list) else f"{content}\n\n{ask}"
        )
        messages[-1] = last
        retry["messages"] = messages
    return retry


def _extract_azure_openai(
    client: Any,
    config: ExtractionConfig,
    prompt: str,
    system_prompt: Optional[str] = None,
) -> Dict[str, Any]:
    """Azure OpenAI: the OpenAI request on the customer's resource; ``model`` is the deployment."""
    return _extract_openai(client, config, prompt, system_prompt, provider="azure_openai")


def _extract_openai(
    client: Any,
    config: ExtractionConfig,
    prompt: str,
    system_prompt: Optional[str] = None,
    provider: str = "openai",
) -> Dict[str, Any]:
    """Call OpenAI API and return parsed JSON + usage metadata."""
    messages = []
    if system_prompt:
        messages.append({"role": "system", "content": system_prompt})
    messages.append({"role": "user", "content": _openai_content(prompt)})

    kwargs: Dict[str, Any] = {"model": config.model, "messages": messages}
    if _is_reasoning_model(config.model):
        # GPT-5 / o-series: max_completion_tokens only, and no temperature but the default.
        kwargs["max_completion_tokens"] = config.max_tokens
    else:
        kwargs["temperature"] = config.temperature
        kwargs["max_tokens"] = config.max_tokens
    if config.response_format == "json":
        kwargs["response_format"] = {"type": "json_object"}

    start = time.perf_counter()
    try:
        response = client.chat.completions.create(**kwargs)
    except Exception as exc:  # an Azure deployment name need not say which model is behind it
        retry = _reasoning_retry_kwargs(kwargs, exc) or _json_mode_retry_kwargs(kwargs, exc)
        if retry is None:
            raise
        try:
            response = client.chat.completions.create(**retry)
        except Exception as exc2:
            again = _reasoning_retry_kwargs(retry, exc2) or _json_mode_retry_kwargs(retry, exc2)
            if again is None:
                raise
            response = client.chat.completions.create(**again)
    elapsed_ms = int((time.perf_counter() - start) * 1000)

    choice = response.choices[0]
    usage = response.usage

    # Parse JSON response (some providers fence it as ```json ... ```)
    raw_text = choice.message.content or ""
    extracted = _parse_model_json(raw_text)

    # Lineage metadata
    extracted["_lakelogic_llm_model"] = getattr(response, "model", None) or config.model
    extracted["_lakelogic_llm_provider"] = provider
    extracted["_lakelogic_llm_prompt_hash"] = _instruction_hash(config)
    extracted["_lakelogic_llm_token_input"] = usage.prompt_tokens if usage else 0
    extracted["_lakelogic_llm_token_output"] = usage.completion_tokens if usage else 0
    extracted["_lakelogic_llm_latency_ms"] = elapsed_ms

    extracted["_lakelogic_llm_cost_usd"] = _cost_usd(
        config, extracted["_lakelogic_llm_token_input"], extracted["_lakelogic_llm_token_output"]
    )

    return extracted


def _extract_anthropic(
    client: Any,
    config: ExtractionConfig,
    prompt: str,
    system_prompt: Optional[str] = None,
) -> Dict[str, Any]:
    """Call Anthropic API and return parsed JSON + usage metadata."""
    kwargs: Dict[str, Any] = {
        "model": config.model,
        "max_tokens": config.max_tokens,
        "messages": [
            {
                "role": "user",
                "content": str(prompt)
                if not getattr(prompt, "pictures", ())
                else [
                    *(
                        {"type": "image", "source": {"type": "base64", "media_type": "image/jpeg", "data": _b64(p)}}
                        for p in prompt.pictures
                    ),
                    {"type": "text", "text": str(prompt)},
                ],
            }
        ],
    }
    if system_prompt:
        kwargs["system"] = system_prompt

    start = time.perf_counter()
    response = client.messages.create(**kwargs)
    elapsed_ms = int((time.perf_counter() - start) * 1000)

    raw_text = response.content[0].text if response.content else ""
    try:
        extracted = json.loads(raw_text)
    except json.JSONDecodeError:
        extracted = {"_raw_response": raw_text, "_parse_error": True}

    extracted["_lakelogic_llm_model"] = response.model
    extracted["_lakelogic_llm_provider"] = "anthropic"
    extracted["_lakelogic_llm_prompt_hash"] = _instruction_hash(config)
    extracted["_lakelogic_llm_token_input"] = response.usage.input_tokens
    extracted["_lakelogic_llm_token_output"] = response.usage.output_tokens
    extracted["_lakelogic_llm_latency_ms"] = elapsed_ms
    extracted["_lakelogic_llm_cost_usd"] = _cost_usd(
        config, extracted["_lakelogic_llm_token_input"], extracted["_lakelogic_llm_token_output"]
    )

    return extracted


def _parse_model_json(raw_text: str) -> Dict[str, Any]:
    """The model's JSON object; a reply fenced as ```json … ``` is unwrapped first."""
    text = (raw_text or "").strip()
    fenced = re.match(r"^```(?:json)?\s*(.*?)\s*```$", text, re.DOTALL)
    if fenced:
        text = fenced.group(1)
    try:
        parsed = json.loads(text)
    except json.JSONDecodeError:
        return {"_raw_response": raw_text, "_parse_error": True}
    return parsed if isinstance(parsed, dict) else {"_raw_response": raw_text, "_parse_error": True}


def _extract_google(
    client: Any,
    config: ExtractionConfig,
    prompt: str,
    system_prompt: Optional[str] = None,
) -> Dict[str, Any]:
    """Gemini via ``google-genai``: ``client.models.generate_content``."""
    gen_config: Dict[str, Any] = {"max_output_tokens": config.max_tokens, "temperature": config.temperature}
    if config.response_format == "json":
        gen_config["response_mime_type"] = "application/json"
    if system_prompt:
        gen_config["system_instruction"] = system_prompt

    start = time.perf_counter()
    response = client.models.generate_content(
        model=_require_model(config, "google"),
        contents=str(prompt)
        if not getattr(prompt, "pictures", ())
        else [
            {
                "role": "user",
                "parts": [
                    *({"inline_data": {"mime_type": "image/jpeg", "data": p}} for p in prompt.pictures),
                    {"text": str(prompt)},
                ],
            }
        ],
        config=gen_config,
    )
    elapsed_ms = int((time.perf_counter() - start) * 1000)

    extracted = _parse_model_json(getattr(response, "text", "") or "")
    usage = getattr(response, "usage_metadata", None)
    extracted["_lakelogic_llm_model"] = config.model
    extracted["_lakelogic_llm_provider"] = "google"
    extracted["_lakelogic_llm_prompt_hash"] = _instruction_hash(config)
    extracted["_lakelogic_llm_token_input"] = int(getattr(usage, "prompt_token_count", 0) or 0)
    extracted["_lakelogic_llm_token_output"] = int(getattr(usage, "candidates_token_count", 0) or 0)
    extracted["_lakelogic_llm_latency_ms"] = elapsed_ms
    extracted["_lakelogic_llm_cost_usd"] = _cost_usd(
        config, extracted["_lakelogic_llm_token_input"], extracted["_lakelogic_llm_token_output"]
    )
    return extracted


def _extract_bedrock(
    client: Any,
    config: ExtractionConfig,
    prompt: str,
    system_prompt: Optional[str] = None,
) -> Dict[str, Any]:
    """Bedrock's Converse API — one request shape for every model family on Bedrock (Claude,
    Nova, Llama, Mistral). Converse has no JSON mode, so the prompt asks for JSON."""
    text = prompt
    if config.response_format == "json":
        text = f"{prompt}\n\nReply with a single JSON object and nothing else."
    kwargs: Dict[str, Any] = {
        "modelId": _require_model(config, "bedrock", "model id"),
        "messages": [
            {
                "role": "user",
                "content": [
                    *({"image": {"format": "jpeg", "source": {"bytes": p}}} for p in getattr(prompt, "pictures", ())),
                    {"text": text},
                ],
            }
        ],
        "inferenceConfig": {"maxTokens": config.max_tokens, "temperature": config.temperature},
    }
    if system_prompt:
        kwargs["system"] = [{"text": system_prompt}]

    start = time.perf_counter()
    response = client.converse(**kwargs)
    elapsed_ms = int((time.perf_counter() - start) * 1000)

    parts = ((response.get("output") or {}).get("message") or {}).get("content") or []
    raw_text = "".join(p.get("text", "") for p in parts if isinstance(p, dict))
    extracted = _parse_model_json(raw_text)
    usage = response.get("usage") or {}
    extracted["_lakelogic_llm_model"] = config.model
    extracted["_lakelogic_llm_provider"] = "bedrock"
    extracted["_lakelogic_llm_prompt_hash"] = _instruction_hash(config)
    extracted["_lakelogic_llm_token_input"] = int(usage.get("inputTokens", 0) or 0)
    extracted["_lakelogic_llm_token_output"] = int(usage.get("outputTokens", 0) or 0)
    extracted["_lakelogic_llm_latency_ms"] = elapsed_ms
    extracted["_lakelogic_llm_cost_usd"] = _cost_usd(
        config, extracted["_lakelogic_llm_token_input"], extracted["_lakelogic_llm_token_output"]
    )
    return extracted


def _extract_regex(
    config: ExtractionConfig,
    prompt: str,
    system_prompt: Optional[str] = None,
) -> Dict[str, Any]:
    """
    Deterministic, offline extraction via regex — no LLM, no network.

    ``config.patterns`` maps each output field to a regex with one capture group,
    applied to the ``text_column`` value (``prompt``). A field whose pattern does
    not match yields ``None``. Because it is fully deterministic and engine-neutral,
    this provider makes the extraction path testable and conformance-checkable, and
    is a genuinely useful option for semi-structured text where an LLM is overkill.
    """
    import re as _re

    patterns = getattr(config, "patterns", None) or {}
    text = prompt or ""
    extracted: Dict[str, Any] = {}
    for field, pattern in patterns.items():
        try:
            m = _re.search(pattern, text)
        except _re.error as exc:  # bad pattern → surface, don't silently drop
            raise ValueError(f"extraction.patterns['{field}'] is not a valid regex: {exc}") from exc
        extracted[field] = (m.group(1) if m.groups() else m.group(0)) if m else None
    extracted["_lakelogic_llm_provider"] = "regex"
    extracted["_lakelogic_llm_cost_usd"] = 0.0
    return extracted


def _extract_local(
    config: ExtractionConfig,
    prompt: str,
    system_prompt: Optional[str] = None,
) -> Dict[str, Any]:
    """
    Extract using a local HuggingFace model.

    If ``config.model == 'auto'``, uses the per-field ``extraction_task``
    routing.  Otherwise loads the specified model as a text-generation
    pipeline.
    """
    from lakelogic.engines.model_registry import load_model

    full_prompt = f"{system_prompt}\n\n{prompt}" if system_prompt else prompt

    start = time.perf_counter()
    pipe = load_model("local_llm", model_override=config.model if config.model != "auto" else None)
    result = pipe(full_prompt, max_new_tokens=config.max_tokens, return_full_text=False)
    elapsed_ms = int((time.perf_counter() - start) * 1000)

    raw_text = result[0]["generated_text"] if result else ""
    try:
        extracted = json.loads(raw_text)
    except json.JSONDecodeError:
        extracted = {"_raw_response": raw_text, "_parse_error": True}

    extracted["_lakelogic_llm_model"] = config.model
    extracted["_lakelogic_llm_provider"] = "local"
    extracted["_lakelogic_llm_prompt_hash"] = _instruction_hash(config)
    extracted["_lakelogic_llm_token_input"] = 0
    extracted["_lakelogic_llm_token_output"] = 0
    extracted["_lakelogic_llm_latency_ms"] = elapsed_ms
    extracted["_lakelogic_llm_cost_usd"] = 0.0

    return extracted


def _extract_unstructured(
    config: ExtractionConfig,
    prompt: str,
    system_prompt: Optional[str] = None,
) -> Dict[str, Any]:
    """
    Extract structured elements from text or documents using ``unstructured``.

    Maps partitioned element categories (Title, NarrativeText, Table, etc.)
    to output_schema fields via the ``extraction_task`` hint on each field.

    Supported ``extraction_task`` values:
      - title       — Title elements
      - narrative   — NarrativeText / body paragraphs
      - table       — Table elements
      - list        — ListItem elements
      - header      — Header elements
      - all         — concatenation of all elements (default)
    """
    try:
        from unstructured.partition.auto import partition as partition_auto
        from unstructured.partition.text import partition_text
    except ImportError:
        raise ImportError(
            "unstructured is required for provider='unstructured' (Python 3.11+). "
            "Install with: pip install 'lakelogic[extraction]'"
        )

    start = time.perf_counter()

    # Partition: if the prompt looks like a file path, use auto partition;
    # otherwise treat it as raw text.
    import os

    if os.path.isfile(prompt):
        elements = partition_auto(filename=prompt)
    else:
        elements = partition_text(text=prompt)

    # Map element categories to extraction_task names
    _CATEGORY_MAP: Dict[str, List[str]] = {
        "title": ["Title"],
        "narrative": ["NarrativeText"],
        "table": ["Table"],
        "list": ["ListItem"],
        "header": ["Header"],
        "image": ["Image"],
        "all": [],  # sentinel — matches everything
    }

    extracted: Dict[str, Any] = {}
    for field in config.output_schema:
        task = (field.extraction_task or "all").lower()
        target_cats = _CATEGORY_MAP.get(task)
        if target_cats is None:
            # Unknown task — try matching category name directly
            target_cats = [task.title()]
        if not target_cats:  # "all"
            matched = [el.text for el in elements if el.text]
        else:
            matched = [el.text for el in elements if el.category in target_cats and el.text]
        extracted[field.name] = "\n".join(matched) if matched else None

    elapsed_ms = int((time.perf_counter() - start) * 1000)

    # Lineage metadata
    extracted["_lakelogic_llm_model"] = "unstructured"
    extracted["_lakelogic_llm_provider"] = "unstructured"
    extracted["_lakelogic_llm_prompt_hash"] = _prompt_hash(config.prompt_template or "")
    extracted["_lakelogic_llm_token_input"] = 0
    extracted["_lakelogic_llm_token_output"] = 0
    extracted["_lakelogic_llm_latency_ms"] = elapsed_ms
    extracted["_lakelogic_llm_cost_usd"] = 0.0

    return extracted


def _extract_pdfplumber(
    file_path: str,
    config: ExtractionConfig,
) -> List[Dict[str, Any]]:
    """
    Extract table data from a PDF using ``pdfplumber``.

    Maps table columns to ``output_schema`` fields by name matching.
    Fields with ``extraction_task: metadata`` are extracted from page text
    using a regex pattern supplied in ``extraction_examples[0]``.

    Returns a list of dicts (one per table row).
    """
    try:
        import pdfplumber
    except ImportError:
        raise ImportError(
            "pdfplumber is required for provider='pdfplumber'. Install with: pip install lakelogic[extraction-ocr]"
        )

    import re as _re

    start = time.perf_counter()

    with pdfplumber.open(file_path) as doc:
        all_text = "\n".join(page.extract_text() or "" for page in doc.pages)
        all_tables: list = []
        for page in doc.pages:
            for tbl in page.extract_tables() or []:
                if tbl:
                    all_tables.append(tbl)

    # Separate metadata fields (from text) vs table fields
    metadata_values: Dict[str, Any] = {}
    table_field_names: List[str] = []
    types = {f.name: f.type for f in config.output_schema}
    order = _date_order(config)

    for field in config.output_schema:
        task = (field.extraction_task or "").lower()
        if task == "metadata":
            # Use first extraction_example as regex pattern
            pattern = field.extraction_examples[0] if field.extraction_examples else None
            if pattern:
                match = _re.search(pattern, all_text)
                metadata_values[field.name] = _as_document_value(match.group(1), field.type, order) if match else None
            else:
                metadata_values[field.name] = None
        else:
            table_field_names.append(field.name)

    # Map table columns to schema fields by name similarity
    rows: List[Dict[str, Any]] = []
    for table in all_tables:
        if len(table) < 2:
            continue
        header_raw = table[0]
        header = [h.lower().replace(" ", "_") if h else "" for h in header_raw]

        # Build column mapping: schema_field_name → table_column_index
        col_map: Dict[str, int] = {}
        for fn in table_field_names:
            fn_lower = fn.lower()
            for idx, col_name in enumerate(header):
                if fn_lower == col_name or fn_lower in col_name or col_name in fn_lower:
                    col_map[fn] = idx
                    break

        # Skip pseudo-tables that don't actually map to any schema field —
        # pdfplumber's table detector over-fires on structured prose (e.g.
        # "Name: X / Licence No: Y / DOB: Z" PDFs that aren't really tables),
        # which previously emitted N duplicate metadata-only rows per PDF.
        # If no schema columns matched, treat this "table" as noise.
        if not col_map:
            continue

        for data_row in table[1:]:
            row: Dict[str, Any] = {}
            row.update(metadata_values)
            for fn, col_idx in col_map.items():
                row[fn] = _as_document_value(data_row[col_idx] if col_idx < len(data_row) else None, types[fn], order)
            rows.append(row)

    elapsed_ms = int((time.perf_counter() - start) * 1000)

    # Lineage metadata on every row
    for row in rows:
        row["_lakelogic_llm_model"] = "pdfplumber"
        row["_lakelogic_llm_provider"] = "pdfplumber"
        row["_lakelogic_llm_latency_ms"] = elapsed_ms
        row["_lakelogic_llm_cost_usd"] = 0.0

    # Fallback: if no tables found, return full text as a single row
    if not rows:
        fallback: Dict[str, Any] = {}
        fallback.update(metadata_values)
        for fn in table_field_names:
            fallback[fn] = all_text if fn in ("full_text", "text", "body") else None
        fallback["_lakelogic_llm_model"] = "pdfplumber"
        fallback["_lakelogic_llm_provider"] = "pdfplumber"
        fallback["_lakelogic_llm_latency_ms"] = elapsed_ms
        fallback["_lakelogic_llm_cost_usd"] = 0.0
        rows.append(fallback)

    return rows


#: Providers that read a FILE path rather than a text column — one list, used by the processor
#: wherever it routes rows to file extraction (2026-10-23; it kept four copies).
FILE_PROVIDERS = frozenset({"pdfplumber", "rapidocr", "easyocr", "document"})


def _extract_rapidocr(
    file_path: str,
    config: ExtractionConfig,
) -> List[Dict[str, Any]]:
    """
    Extract text from an image with RapidOCR (ONNX Runtime; no PyTorch) — the OCR that
    ``lakelogic[documents]`` installs and ``core.text_extraction`` uses, so a pipeline and
    ``extract_text`` read an image the same way. Same row shape as ``easyocr``.
    """
    from lakelogic.core.text_extraction import _rapidocr

    start = time.perf_counter()
    result = _rapidocr()(file_path)
    if hasattr(result, "txts"):  # rapidocr 3.x: an output object -> (box, text, score) rows
        lines = [(None, t, s) for t, s in zip(result.txts or (), result.scores or ()) if t]
    else:  # rapidocr-onnxruntime: (rows of [box, text, score], elapsed)
        lines = [r for r in (result[0] or []) if len(r) > 2 and r[1]]
    ocr_text = "\n".join(r[1] for r in lines)

    extracted: Dict[str, Any] = {}
    for field in config.output_schema:
        task = (field.extraction_task or "all").lower()
        if task == "lines":
            extracted[field.name] = [r[1] for r in lines]
        elif task == "confidence":
            extracted[field.name] = [round(float(r[2]), 3) for r in lines]
        else:
            extracted[field.name] = ocr_text

    extracted["_lakelogic_llm_model"] = "rapidocr"
    extracted["_lakelogic_llm_provider"] = "rapidocr"
    extracted["_lakelogic_llm_latency_ms"] = int((time.perf_counter() - start) * 1000)
    extracted["_lakelogic_llm_cost_usd"] = 0.0
    return [extracted]


def _document_patterns(config: ExtractionConfig) -> Dict[str, str]:
    """Each output field's pattern: ``extraction.patterns[field]``, else a ``metadata`` field's
    first ``extraction_examples`` entry — the two places a contract already writes one."""
    patterns = dict(getattr(config, "patterns", None) or {})
    for field in config.output_schema:
        if field.name in patterns:
            continue
        task = (field.extraction_task or "").lower()
        examples = list(field.extraction_examples or [])
        if task == "metadata" and examples:
            patterns[field.name] = str(examples[0])
    return patterns


#: Characters OCR swaps for one another in printed labels ("c0st", "Tota1", "5tatus").
_OCR_CONFUSABLE = {
    "o": "[oO0]",
    "O": "[oO0]",
    "0": "[oO0]",
    "l": "[lI1|]",
    "I": "[lI1|]",
    "1": "[lI1|]",
    "s": "[sS5]",
    "S": "[sS5]",
    "5": "[sS5]",
}


def _ocr_tolerant(pattern: str) -> Optional[str]:
    """``pattern`` with its LABEL — the literal text before the first capture group — matching
    the usual OCR letter/digit swaps and any spacing. The capture group and everything after it
    are unchanged, so a value is never altered, only found. None when there is no plain label."""
    import re as _re

    m = _re.match(r"((?:\\.|[^\\(\[])*?)(\(.*)$", pattern, _re.DOTALL)
    if not m or not m.group(1).strip():
        return None
    label, rest = m.group(1), m.group(2)
    out = []
    i = 0
    while i < len(label):
        ch = label[i]
        if ch == "\\" and i + 1 < len(label):  # keep escapes such as \s and \. as written
            out.append(label[i : i + 2])
            i += 2
            continue
        if ch.isspace():
            out.append(r"\s*")
        elif ch in _OCR_CONFUSABLE:
            out.append(_OCR_CONFUSABLE[ch])
        elif ch.isalpha():
            out.append(f"[{ch.lower()}{ch.upper()}]")
        else:
            # Already regex syntax (a quantifier after an escape, ":", "-"…): kept as written.
            out.append(ch)
        i += 1
    return "".join(out) + rest


#: Numeric contract types: a value printed in a document for people ("1,250.00") is read as one.
_NUMERIC_TYPES = {"integer", "int", "long", "bigint", "double", "float", "decimal", "number"}
#: Thousands grouped with commas (or spaces), a dot for decimals: "1,250.00", "12 040", "-3,000".
_GROUPED_NUMBER = re.compile(r"^[-+]?\d{1,3}(?:[, ]\d{3})+(?:\.\d+)?$")


#: Full stops between the thousands AND before two decimals: "92.501.93".
_COMMAS_READ_AS_STOPS = re.compile(r"^-?\d{1,3}(?:[.,]\d{3})*\.\d{3}(?:[.,]\d{3})*\.\d{2}$")


def _as_document_number(value: Optional[str], field_type: Optional[str]) -> Optional[str]:
    """A number as a document prints it, as the contract's type reads it: thousands separators
    dropped ("1,250.00" -> "1250.00") for a numeric field only. Anything that is not plainly
    grouped digits — "1.250,00", "12,5", "GBP 3" — is left exactly as read, so the cast
    quarantines it with the real value instead of this guessing a locale. "6.051.53" is 6051.53
    and no guess: OCR reads a faint comma as a full stop, and no country writes a number so."""
    if value is None or str(field_type or "").lower().split("(")[0] not in _NUMERIC_TYPES:
        return value
    v = value.strip()
    if _COMMAS_READ_AS_STOPS.match(v):
        whole, _, cents = v.rpartition(".")
        return re.sub(r"[.,]", "", whole) + "." + cents
    return v.replace(",", "").replace(" ", "") if _GROUPED_NUMBER.match(v) else value


#: The order a contract says its documents print a date in (``extraction.date_order``).
DATE_ORDERS = ("day_first", "month_first")
_DATE_TIME = r"(?:[ T,]+(\d{1,2}:\d{2}(?::\d{2})?))?$"
_ISO_DATE = re.compile(r"^\d{4}-\d{2}-\d{2}(?!\d)")
_DIGIT_DATE = re.compile(r"^(\d{1,2})\s*([/.-])\s*(\d{1,2})\s*\2\s*(\d{4})" + _DATE_TIME)
_DAY_MONTH_NAME = re.compile(r"^(\d{1,2})(?:st|nd|rd|th)?[\s./-]*([A-Za-z]{3,9})[\s.,/-]*(\d{4})" + _DATE_TIME)
_MONTH_NAME_DAY = re.compile(r"^([A-Za-z]{3,9})[\s.]*(\d{1,2})(?:st|nd|rd|th)?[\s,]+(\d{4})" + _DATE_TIME)


def _date_order(config: Any) -> Optional[str]:
    order = _setting(config, "date_order")
    if order is not None and order not in DATE_ORDERS:
        raise ValueError(f"extraction.date_order must be {' or '.join(DATE_ORDERS)}, not {order!r}")
    return order


def _iso(year: int, month: int, day: int) -> Optional[str]:
    from datetime import date

    try:
        return date(year, month, day).isoformat()
    except ValueError:
        return None


def _as_document_date(value: Optional[str], field_type: Optional[str], order: Optional[str] = None) -> Optional[str]:
    """A date as a document prints it, as ISO, for a ``date`` or ``timestamp`` field only.

    A month written as a word says which number is the day. "02/11/2026" does not: it is read in the
    contract's ``date_order``, and with none declared only when one part is above 12. Anything else,
    a two digit year included, is left exactly as printed, so the document is quarantined with the
    real value instead of loading the wrong day."""
    kind = str(field_type or "").lower()
    if value is None or kind not in ("date", "timestamp"):
        return value
    v = " ".join(str(value).split())
    if _ISO_DATE.match(v):
        return value
    out = time_of_day = None
    if m := _DIGIT_DATE.match(v):
        a, b, year, time_of_day = int(m.group(1)), int(m.group(3)), int(m.group(4)), m.group(5)
        day_first, month_first = _iso(year, b, a), _iso(year, a, b)
        if order:
            out = day_first if order == "day_first" else month_first
        elif not (day_first and month_first) or day_first == month_first:
            out = day_first or month_first
    elif m := _DAY_MONTH_NAME.match(v):
        out, time_of_day = _iso(int(m.group(3)), _month_number(m.group(2)), int(m.group(1))), m.group(4)
    elif m := _MONTH_NAME_DAY.match(v):
        out, time_of_day = _iso(int(m.group(3)), _month_number(m.group(1)), int(m.group(2))), m.group(4)
    if out is None:
        return value
    return f"{out} {time_of_day}" if time_of_day and kind == "timestamp" else out


def _month_number(name: str) -> int:
    """1 to 12, or 0 for a word that is no month ("Sept" is one)."""
    word = name.lower()
    return next((i for i, month in enumerate(_MONTHS, 1) if month.startswith(word) or word == "sept" and i == 9), 0)


def _as_document_value(value: Optional[str], field_type: Optional[str], order: Optional[str]) -> Optional[str]:
    """What a document prints for people, as the field's type reads it."""
    return _as_document_date(_as_document_number(value, field_type), field_type, order)


def _day_and_month_as_printed(iso: str, order: Optional[str], text: str) -> str:
    """A model's ISO date with its day and month put back in the page's order. Asked for the date as
    printed, some models answer in ISO and read 02/11/2026 as 11 February (2026-12-12). Changed only
    when the page prints the swapped date and not the one the model gave."""
    m = re.match(r"^(\d{4})-(\d{2})-(\d{2})(.*)$", iso)
    if not m or not order or not text:
        return iso
    year, month, day = int(m.group(1)), int(m.group(2)), int(m.group(3))
    printed = {
        _as_document_date(f"{a}/{b}/{y}", "date", order)
        for a, b, y in re.findall(r"(?<!\d)(\d{1,2})[/.-](\d{1,2})[/.-](\d{4})(?!\d)", text)
    }
    swapped = _iso(year, day, month)
    return swapped + m.group(4) if swapped in printed and iso[:10] not in printed else iso


def _put_dates_in_order(extracted: Dict[str, Any], config: Any, text: str) -> None:
    """Every date a model read, the document's and each item's, in the contract's ``date_order``.
    Told the order, a model still read 04/12/2026 as 12 April, at full confidence (2026-12-14)."""
    order = _date_order(config)
    dates = {f.name: f.type for f in config.output_schema if str(f.type).lower() in ("date", "timestamp")}
    listed = extracted.get("line_items")
    items = [i for i in (listed if isinstance(listed, list) else [listed]) if isinstance(i, dict)]
    for values in (extracted, *items):
        for name, kind in dates.items():
            if isinstance(values.get(name), str):
                value = _as_document_date(values[name], kind, order)
                values[name] = _day_and_month_as_printed(value, order, text)


#: Internal: the text a document was read to, between ``_extract_document`` and ``extract_file``.
_READ_TEXT = "_lakelogic_read_text"


def _extract_document(
    file_path: str,
    config: ExtractionConfig,
) -> List[Dict[str, Any]]:
    """
    Structured fields from ANY document, offline: ``core.text_extraction.extract_text`` reads
    the file (PDF with or without a text layer, image, Word, PowerPoint, Excel, text, email),
    then each field's regex (group 1 is the value) is applied to that text.

    The same reader Lakehouse Studio previews documents with, so a field Studio found in a
    sample is found the same way by the deployed pipeline. Deterministic and free: no model,
    no network. A field with no pattern and task ``all`` (or none) receives the whole text; a
    pattern that does not match yields None, so the contract's rules decide what happens next.
    One row per file.
    """
    import re as _re

    from lakelogic.core.text_extraction import extract_text

    start = time.perf_counter()
    text = extract_text(file_path).as_plain_text()
    # OCR returns each detected box on its own line ("Licence\nNo: RF-1"), so a pattern written
    # for one line also gets the text with whitespace runs collapsed to single spaces.
    flat = " ".join(text.split())
    patterns = _document_patterns(config)
    order = _date_order(config)

    lines = [ln.strip() for ln in text.splitlines() if ln.strip()]

    def _within_a_line(value: str) -> str:
        """A capture made on the JOINED text, cut back to the line it starts on: `(.+)` there
        ran past the value into every line after it ("Jerry Meyers PHOTO Date of birth")."""
        for ln in lines:
            if value.startswith(ln):
                return ln
            if ln.startswith(value):
                return value
        return value

    extracted: Dict[str, Any] = {}
    for field in config.output_schema:
        pattern = patterns.get(field.name)
        if pattern:
            joined = False
            try:
                m = _re.search(pattern, text, _re.MULTILINE)
                if m is None:
                    m, joined = _re.search(pattern, flat), True
            except _re.error as exc:  # a bad pattern is a contract error, never a silent None
                raise ValueError(f"extraction pattern for '{field.name}' is not a valid regex: {exc}") from exc
            if m is None:
                # A scanned or photographed label OCR misread ("Estimated c0st:"): retry with the
                # label tolerant of letter/digit swaps; the value's own pattern is untouched.
                tolerant = _ocr_tolerant(pattern)
                if tolerant:
                    try:
                        m, joined = _re.search(tolerant, flat), True
                    except _re.error:
                        m = None
            value = (m.group(1) if m.groups() else m.group(0)).strip() if m else None
            value = _within_a_line(value) if (value and joined) else value
            extracted[field.name] = _as_document_value(value, field.type, order)
        elif (field.extraction_task or "all").lower() in ("all", "text"):
            extracted[field.name] = text
        else:
            extracted[field.name] = None

    extracted[_READ_TEXT] = text  # for ``extract_file``: a model reading it again needs the text
    extracted["_lakelogic_llm_model"] = "document"
    extracted["_lakelogic_llm_provider"] = "document"
    extracted["_lakelogic_llm_latency_ms"] = int((time.perf_counter() - start) * 1000)
    extracted["_lakelogic_llm_cost_usd"] = 0.0
    return [extracted]


def _extract_easyocr(
    file_path: str,
    config: ExtractionConfig,
) -> List[Dict[str, Any]]:
    """
    Extract text from an image using ``easyocr`` (PyTorch).

    Returns a list of dicts (typically a single row with extracted text).
    """
    try:
        import easyocr
    except ImportError as e:
        if "easyocr" in str(e):
            raise ImportError(
                "easyocr is required for provider='easyocr' (it brings PyTorch). Install with: "
                "pip install easyocr — or use provider='rapidocr' (pip install 'lakelogic[documents]')"
            ) from e
        raise e

    start = time.perf_counter()

    # Suppress verbose easyocr startup prints if possible
    import logging

    logging.getLogger("easyocr").setLevel(logging.ERROR)

    # Note: caching the reader in production is recommended, but for single-shot:
    reader = easyocr.Reader(["en"], gpu=False, verbose=False)
    ocr_results = reader.readtext(file_path)
    # easyocr returns list of tuples: (bbox, text, prob)
    ocr_text = "\n".join([r[1] for r in ocr_results]) if ocr_results else ""

    # Map to output_schema fields
    extracted: Dict[str, Any] = {}
    for field in config.output_schema:
        task = (field.extraction_task or "all").lower()
        if task == "all":
            extracted[field.name] = ocr_text
        elif task == "lines":
            extracted[field.name] = [r[1] for r in ocr_results] if ocr_results else []
        elif task == "confidence":
            extracted[field.name] = [round(float(r[2]), 3) for r in ocr_results] if ocr_results else []
        else:
            extracted[field.name] = ocr_text

    elapsed_ms = int((time.perf_counter() - start) * 1000)

    extracted["_lakelogic_llm_model"] = "easyocr"
    extracted["_lakelogic_llm_provider"] = "easyocr"
    extracted["_lakelogic_llm_latency_ms"] = elapsed_ms
    extracted["_lakelogic_llm_cost_usd"] = 0.0

    return [extracted]


def _extract_spacy(
    config: ExtractionConfig,
    prompt: str,
    system_prompt: Optional[str] = None,
) -> Dict[str, Any]:
    """
    Extract named entities and classify text using spaCy.

    Dispatches per-field based on the ``extraction_task`` hint:

      - **ner** — extract entities matching the field name
        (e.g. field ``persons`` → PERSON entities,
        ``organizations`` → ORG entities).  Custom entity labels
        can be specified via ``extraction_examples: ["LABEL"]``.

      - **classification** — keyword-frequency classification into
        the field's ``accepted_values`` list.

      - **sentiment** — polarity via TextBlob (positive / neutral /
        negative).  Falls back to ``"neutral"`` if TextBlob is not
        installed.

    Parameters
    ----------
    config : ExtractionConfig
        Must have ``output_schema`` with per-field ``extraction_task``.
    prompt : str
        The input text to analyse.
    """
    try:
        import spacy
    except ImportError:
        raise ImportError(
            "spacy is required for provider='spacy'. "
            "Install with: pip install spacy && python -m spacy download en_core_web_sm"
        )

    start = time.perf_counter()

    model_name = config.model if config.model != "auto" else "en_core_web_sm"
    try:
        nlp = spacy.load(model_name)
    except OSError:
        # spaCy language models ship separately from the `spacy` package (they are
        # not pip dependencies of lakelogic[nlp]), so `spacy.load` raises OSError
        # [E050] the first time a model is used. Fetch it once, then retry — this
        # makes `provider: spacy` work out of the box in Colab/CI without a manual
        # `python -m spacy download` step.
        logger.info(f"spaCy model '{model_name}' not found — downloading it once (this happens only on first use)…")
        try:
            from spacy.cli import download as _spacy_download

            _spacy_download(model_name)
            nlp = spacy.load(model_name)
        except Exception as exc:  # pragma: no cover - network/model-name failures
            raise OSError(
                f"spaCy model '{model_name}' is not installed and could not be "
                f"downloaded automatically ({exc}). Install it manually with: "
                f"python -m spacy download {model_name}"
            ) from exc
    doc = nlp(prompt)

    # Map field names to spaCy entity labels
    _ENTITY_MAP: Dict[str, str] = {
        "person": "PERSON",
        "persons": "PERSON",
        "people": "PERSON",
        "organization": "ORG",
        "organizations": "ORG",
        "org": "ORG",
        "company": "ORG",
        "location": "GPE",
        "locations": "GPE",
        "place": "GPE",
        "city": "GPE",
        "date": "DATE",
        "dates": "DATE",
        "money": "MONEY",
        "amounts": "MONEY",
        "amount": "MONEY",
        "email": "EMAIL",
        "product": "PRODUCT",
        "products": "PRODUCT",
        "event": "EVENT",
        "events": "EVENT",
    }

    extracted: Dict[str, Any] = {}

    for field in config.output_schema:
        task = (field.extraction_task or "ner").lower()

        if task == "ner":
            # Determine which spaCy label to extract
            if field.extraction_examples:
                label = field.extraction_examples[0].upper()
            else:
                label = _ENTITY_MAP.get(field.name.lower(), field.name.upper())
            entities = list(
                dict.fromkeys(ent.text for ent in doc.ents if ent.label_ == label)
            )  # deduplicated, order-preserving
            extracted[field.name] = ", ".join(entities) if entities else None

        elif task == "classification":
            if field.accepted_values:
                text_lower = prompt.lower()
                scores = {cat: text_lower.count(cat.lower()) for cat in field.accepted_values}
                best = max(scores, key=scores.get) if any(scores.values()) else None
                extracted[field.name] = best
            else:
                extracted[field.name] = None

        elif task == "sentiment":
            # Keyword-boosted sentiment: TextBlob baseline + domain-aware keywords
            _NEG_KEYWORDS = {
                "error",
                "fail",
                "failed",
                "failure",
                "broken",
                "cracked",
                "bug",
                "crash",
                "block",
                "blocking",
                "wrong",
                "unhelpful",
                "terrible",
                "awful",
                "horrible",
                "charged",
                "cancelled",
                "canceled",
                "refund",
                "complaint",
                "urgent",
                "warning",
                "outage",
                "down",
                "fix",
                "unacceptable",
                "disappointed",
                "frustrat",
                "angry",
            }
            _POS_KEYWORDS = {
                "thank",
                "thanks",
                "helpful",
                "great",
                "excellent",
                "love",
                "awesome",
                "amazing",
                "perfect",
                "resolved",
                "happy",
                "pleased",
                "recommend",
                "fantastic",
                "wonderful",
                "impressed",
            }

            text_lower = prompt.lower()

            neg_hits = sum(1 for kw in _NEG_KEYWORDS if kw in text_lower)
            pos_hits = sum(1 for kw in _POS_KEYWORDS if kw in text_lower)

            try:
                from textblob import TextBlob  # type: ignore[import-untyped]

                polarity = TextBlob(prompt).sentiment.polarity
            except ImportError:
                polarity = 0.0

            # Boost polarity with keyword signals
            polarity += (pos_hits - neg_hits) * 0.3

            if polarity > 0.1:
                extracted[field.name] = "positive"
            elif polarity < -0.1:
                extracted[field.name] = "negative"
            else:
                extracted[field.name] = "neutral"

        else:
            logger.warning(f"Unknown extraction_task '{task}' for field '{field.name}'")
            extracted[field.name] = None

    elapsed_ms = int((time.perf_counter() - start) * 1000)

    # Lineage metadata
    extracted["_lakelogic_llm_model"] = model_name
    extracted["_lakelogic_llm_provider"] = "spacy"
    extracted["_lakelogic_llm_prompt_hash"] = _prompt_hash(config.prompt_template or "")
    extracted["_lakelogic_llm_token_input"] = 0
    extracted["_lakelogic_llm_token_output"] = 0
    extracted["_lakelogic_llm_latency_ms"] = elapsed_ms
    extracted["_lakelogic_llm_cost_usd"] = 0.0

    return extracted


_PROVIDER_EXTRACT = {
    "openai": _extract_openai,
    "azure_openai": _extract_azure_openai,
    "anthropic": _extract_anthropic,
    "google": _extract_google,
    "bedrock": _extract_bedrock,
    "vertex_ai": (
        lambda client, config, prompt, system_prompt=None: _extract_openai(
            client, config, prompt, system_prompt, provider="vertex_ai"
        )
    ),
    **{
        name: (
            lambda client, config, prompt, system_prompt=None, _p=name: _extract_openai(
                client, config, prompt, system_prompt, provider=_p
            )
        )
        for name in OPENAI_COMPATIBLE
    },
}

#: Providers that send each row's TEXT to a model. A documents source read by one of these is
#: read to text first (``DataProcessor._model_document_frame``).
MODEL_EXTRACT_PROVIDERS = frozenset(_PROVIDER_EXTRACT)


# ── Cost Pricing Tables ──────────────────────────────────────────────────────

_INPUT_PRICES: Dict[str, float] = {
    # USD per 1M input tokens
    "gpt-4o": 2.50,
    "gpt-4o-mini": 0.15,
    "gpt-4-turbo": 10.00,
    "o1": 15.00,
    "o1-mini": 3.00,
}

_OUTPUT_PRICES: Dict[str, float] = {
    # USD per 1M output tokens
    "gpt-4o": 10.00,
    "gpt-4o-mini": 0.60,
    "gpt-4-turbo": 30.00,
    "o1": 60.00,
    "o1-mini": 12.00,
}


def _table_price(table: Dict[str, float], model: str) -> Optional[float]:
    """The table's price for a model — the LONGEST matching key, so ``gpt-4o-mini`` is not
    priced as ``gpt-4o`` (the first-match loop did that, ~17x too high). None when unknown."""
    name = (model or "").lower()
    hits = [k for k in table if k in name]
    return table[max(hits, key=len)] if hits else None


def _get_input_price(model: str) -> float:
    """Per-1M-token input price for a model (0.0 when unknown — prefer ``_cost_usd``)."""
    return _table_price(_INPUT_PRICES, model) or 0.0


def _get_output_price(model: str) -> float:
    """Per-1M-token output price for a model (0.0 when unknown — prefer ``_cost_usd``)."""
    return _table_price(_OUTPUT_PRICES, model) or 0.0


def _contract_price(config: ExtractionConfig, name: str) -> Optional[float]:
    value = getattr(config, name, None)
    if value is None and getattr(config, "model_extra", None):
        value = config.model_extra.get(name)
    try:
        return float(value) if value not in (None, "") else None
    except (TypeError, ValueError):
        return None


def _cost_usd(config: ExtractionConfig, tokens_in: int, tokens_out: int) -> Optional[float]:
    """What one model call cost, in USD — or None when it cannot be known.

    The contract's own prices win (``extraction.input_price_per_million`` /
    ``output_price_per_million``: the customer's model, region and agreement); then Core's
    table; otherwise None. A model with no known price used to report 0.0 — a confident
    "free" for gpt-5, every Azure deployment, Anthropic, Gemini and Bedrock (2026-11-04).
    """
    price_in = _contract_price(config, "input_price_per_million")
    price_out = _contract_price(config, "output_price_per_million")
    if price_in is None:
        price_in = _table_price(_INPUT_PRICES, config.model)
    if price_out is None:
        price_out = _table_price(_OUTPUT_PRICES, config.model)
    if price_in is None or price_out is None:
        return None
    return round(tokens_in / 1_000_000 * price_in + tokens_out / 1_000_000 * price_out, 6)


# ── Confidence Scoring ────────────────────────────────────────────────────────


# ── Field checks (E8: docs/specs/unstructured-extraction-pipeline.md) ─────────

_MONTHS = [
    "january",
    "february",
    "march",
    "april",
    "may",
    "june",
    "july",
    "august",
    "september",
    "october",
    "november",
    "december",
]


def _squash(text: str) -> str:
    """Lower case, no spaces, no thousands separators or currency signs: how a value and the
    page are compared."""
    return re.sub(r"[\s,£$€¥_]", "", str(text).lower())


def _numbers_in(text: str) -> List[float]:
    out = []
    for m in re.findall(r"-?\d[\d,]*(?:\.\d+)?", text or ""):
        try:
            out.append(float(m.replace(",", "")))
        except ValueError:
            pass
    return out


def _date_forms(value: str) -> List[str]:
    """The ways an ISO date may be printed on a page."""
    m = re.match(r"^(\d{4})-(\d{2})-(\d{2})", value.strip())
    if not m:
        return []
    y, mo, d = int(m.group(1)), int(m.group(2)), int(m.group(3))
    if not 1 <= mo <= 12:
        return []
    month = _MONTHS[mo - 1]
    forms = [
        f"{y}-{mo:02d}-{d:02d}",
        f"{d:02d}/{mo:02d}/{y}",
        f"{d}/{mo}/{y}",
        f"{mo:02d}/{d:02d}/{y}",
        f"{mo}/{d}/{y}",
        f"{d:02d}.{mo:02d}.{y}",
        f"{d}{month}{y}",
        f"{d:02d}{month}{y}",
        f"{d}{month[:3]}{y}",
        f"{d:02d}{month[:3]}{y}",
        f"{month}{d}{y}",
        f"{month[:3]}{d}{y}",
    ]
    return [_squash(f) for f in forms]


def _value_on_page(value: Any, text: str) -> bool:
    """Whether ``value`` is printed in ``text`` - allowing for spacing, case, thousands
    separators, currency signs, number formatting (412500 = 412,500.00) and date formats."""
    page = _squash(text)
    v = _squash(value)
    if not v:
        return True
    if v in page:
        return True
    for form in _date_forms(str(value)):
        if form in page:
            return True
    try:
        number = float(str(value).replace(",", ""))
    except ValueError:
        return False
    return any(abs(n - number) < 1e-6 for n in _numbers_in(text))


def _type_ok(value: Any, ftype: Optional[str]) -> bool:
    t = (ftype or "string").lower().split("(")[0].strip()
    text = str(value).strip()
    if t in ("integer", "int", "long", "bigint"):
        return bool(re.fullmatch(r"-?[\d,]+", text))
    if t in ("double", "float", "decimal", "number"):
        try:
            float(text.replace(",", ""))
            return True
        except ValueError:
            return False
    if t == "boolean":
        return text.lower() in ("true", "false", "yes", "no", "1", "0")
    if t in ("date", "timestamp"):
        return bool(re.match(r"^\d{4}-\d{2}-\d{2}", text))
    return True


def field_checks(
    extracted: Dict[str, Any], config: ExtractionConfig, source_text: Optional[str], skip: Any = ()
) -> Dict[str, Any]:
    """Each field scored by checks that need no model (E8). Per field:

    * missing - a required field (``nullable: false`` or ``required: true``) came back empty
                (0.0); any other is not scored, as a document may simply not state it. When NOTHING
                was read, every field is missing: an empty reading is a failed one;
    * type    - it does not parse as its declared type (0.0);
    * pattern - it does not match the field's ``pattern`` where one is declared (0.0);
    * present - it is not printed in the document's own text (0.3): the value was likely
                invented. Skipped when there is no text to compare (an image sent to a model).

    ``skip``: fields the reader does not produce (already in the input row, such as the file
    path the pipeline fills) - not scored.

    Returns ``{field: {"score", "failed"}}``; a field that passes every check scores 1.0."""
    out: Dict[str, Any] = {}

    def empty(value: Any) -> bool:
        return value is None or str(value).strip() == ""

    scored = [f for f in getattr(config, "output_schema", None) or [] if f.name not in skip]
    nothing_read = all(empty(extracted.get(f.name)) for f in scored)
    for f in scored:
        value = extracted.get(f.name)
        if empty(value):
            if nothing_read or getattr(f, "nullable", None) is False or getattr(f, "required", False) is True:
                out[f.name] = {"score": 0.0, "failed": "missing"}
            continue
        if not _type_ok(value, getattr(f, "type", None)):
            out[f.name] = {"score": 0.0, "failed": "type"}
            continue
        pattern = getattr(f, "pattern", None)
        if pattern:
            try:
                if not re.search(pattern, str(value)):
                    out[f.name] = {"score": 0.0, "failed": "pattern"}
                    continue
            except re.error:
                pass
        if source_text and not _value_on_page(value, source_text):
            out[f.name] = {"score": 0.3, "failed": "not found in document"}
            continue
        out[f.name] = {"score": 1.0, "failed": None}
    return out


#: What a row says when its values came from a page nothing can check them against.
TOO_BLURRED = "The page is too blurred to check what was read from it: ask for a clearer copy."


def _blurred(pictures: List[bytes]) -> bool:
    """Whether any of the page's pictures is blurred."""
    from lakelogic.core.picture_quality import picture_condition

    return any("blurred" in picture_condition(p) for p in pictures)


def _too_blurred_to_check(blurred: bool, text: str) -> bool:
    """A blurred page LakeLogic's own reader got nothing from. A model still fills every field of
    one, with values that look right and are not (2026-12-12: a delivery note's supplier, store and
    four of six product codes, at a confidence of 1.0)."""
    return blurred and len(text.strip()) < 20


def _unconfirmed(checks: Dict[str, Any], row: Dict[str, Any], text: str) -> Dict[str, Any]:
    """``checks`` of a blurred page LakeLogic's own reader partly read: a value that reading does not
    hold is half certain. It is often the model correcting a misread word, and as often the model's
    own misreading (2026-12-12: Nova Lite put a store code in the purchase order, at 1.0)."""
    return {
        k: (
            {"score": 0.5, "failed": "blurred page: not confirmed by a second reading"}
            if c["failed"] is None and not _value_on_page(row.get(k), text)
            else c
        )
        for k, c in checks.items()
    }


def _doubt(checks: Dict[str, Any]) -> Dict[str, Any]:
    """``checks`` where no value read counts as confirmed."""
    return {
        k: {"score": min(c["score"], 0.3), "failed": c["failed"] or "page too blurred to check"}
        for k, c in checks.items()
    }


def _score_confidence(
    extracted: Dict[str, Any],
    config: ExtractionConfig,
    prompt: str,
    source_text: Optional[str] = None,
    skip: Any = (),
) -> float:
    """
    Score extraction confidence.

    Methods:
      - field_checks (default): the weakest field's score from ``field_checks``
      - self_assessment: asks the LLM "rate your confidence 0-1"
      - field_completeness: % of expected fields that are non-null
    """
    confidence_cfg = config.confidence
    if confidence_cfg is None or not confidence_cfg.enabled:
        return 1.0

    # A method the contract did not set is field_checks: counting non-empty fields scored a
    # wrong value like a right one (2026-12-12).
    method = confidence_cfg.method if "method" in confidence_cfg.model_fields_set else "field_checks"

    if method == "field_checks":
        checks = field_checks(extracted, config, source_text, skip)
        return round(min((c["score"] for c in checks.values()), default=1.0), 4)

    if method == "field_completeness":
        expected = [f.name for f in config.output_schema if not f.nullable]
        if not expected:
            return 1.0
        present = sum(1 for f in expected if extracted.get(f) is not None and str(extracted.get(f)).strip() != "")
        return round(present / len(expected), 4)

    if method == "self_assessment":
        # Check if the LLM included a confidence field
        if "_confidence" in extracted:
            try:
                return float(extracted["_confidence"])
            except (ValueError, TypeError):
                pass
        return 0.5  # default if LLM didn't self-assess

    # Any other method: the field checks, never a confident 1.0 for an unknown method.
    checks = field_checks(extracted, config, source_text, skip)
    return round(min((c["score"] for c in checks.values()), default=1.0), 4)


# ── Preprocessing (file → text) ───────────────────────────────────────────────


def _preprocess_pdf(file_path: str, config: Dict[str, Any]) -> str:
    """Extract text from a PDF file using OCR or text extraction."""
    engine = config.get("engine", "rapidocr")

    if engine == "rapidocr":
        # The shared reader: pdfplumber's text layer, RapidOCR for scanned pages.
        from lakelogic.core.text_extraction import extract_text

        return extract_text(file_path).as_plain_text()

    if engine == "easyocr":
        try:
            import easyocr
        except ImportError:
            raise ImportError("easyocr is required for engine='easyocr' (PyTorch). Install with: pip install easyocr")
        reader = easyocr.Reader([config.get("language", "en")])
        results = reader.readtext(file_path)
        return " ".join([text for _, text, _ in results])

    # Fallback: try pdfplumber for text-based PDFs
    try:
        import pdfplumber
    except ImportError:
        raise ImportError("pdfplumber or easyocr required for PDF processing. Install with: pip install pdfplumber")
    text_parts = []
    with pdfplumber.open(file_path) as pdf:
        for page in pdf.pages:
            page_text = page.extract_text()
            if page_text:
                text_parts.append(page_text)
    return "\n\n".join(text_parts)


def _preprocess_audio(file_path: str, config: Dict[str, Any]) -> str:
    """Transcribe audio file using Whisper."""
    from lakelogic.engines.model_registry import load_model

    model_name = config.get("model")
    pipe = load_model("transcription", model_override=model_name)
    result = pipe(file_path)
    return result.get("text", "") if isinstance(result, dict) else str(result)


def _preprocess_image(file_path: str, config: Dict[str, Any]) -> str:
    """Extract text from image via OCR or generate a caption."""
    engine = config.get("engine", "rapidocr")

    if engine == "rapidocr":
        # The shared reader, as for PDFs. The default was EasyOCR (PyTorch), which
        # ``lakelogic[documents]`` does not install, and naming rapidocr returned no text at all.
        from lakelogic.core.text_extraction import extract_text

        return extract_text(file_path).as_plain_text()

    if engine == "easyocr":
        try:
            import easyocr
        except ImportError:
            raise ImportError("easyocr is required for image OCR. Install with: pip install lakelogic[ocr]")
        reader = easyocr.Reader([config.get("language", "en")])
        results = reader.readtext(file_path)
        return " ".join([text for _, text, _ in results])

    if engine in ("blip", "blip2", "caption"):
        from lakelogic.engines.model_registry import load_model

        pipe = load_model("image_captioning")
        result = pipe(file_path)
        return result[0].get("generated_text", "") if result else ""

    return ""


def _preprocess_document(file_path: str, config: Dict[str, Any]) -> str:
    """Any document's text with the shared reader (Word, PowerPoint, Excel, PDF, image…)."""
    from lakelogic.core.text_extraction import extract_text

    return extract_text(file_path).as_plain_text()


_PREPROCESSORS = {
    "document": _preprocess_document,
    "docx": _preprocess_document,
    "pdf": _preprocess_pdf,
    "audio": _preprocess_audio,
    "image": _preprocess_image,
    "video": _preprocess_audio,  # extract audio track → transcribe
}


def preprocess_row(
    row: Dict[str, Any],
    config: ExtractionConfig,
) -> Dict[str, Any]:
    """
    Run preprocessing on a row to convert raw files to text.

    Updates the row dict in-place with the extracted text column.
    """
    prep = config.preprocessing
    if prep is None:
        return row

    file_col = prep.file_column or "file_path"
    file_path = str(row.get(file_col, ""))
    if not file_path:
        return row
    if str(row.get(prep.text_output_column) or "").strip():
        # Already read to text (``run_source`` reads each document once, remote files too).
        return row

    content_type = prep.content_type
    preprocessor = _PREPROCESSORS.get(content_type)
    if preprocessor is None:
        logger.warning(f"No preprocessor for content_type='{content_type}'")
        return row

    ocr_config = prep.ocr or prep.transcription or {}
    extracted_text = preprocessor(file_path, ocr_config)

    row[prep.text_output_column] = extracted_text
    return row


# ── Main Extraction Pipeline ─────────────────────────────────────────────────


# Columns that carry a file path on a binary/file source, most-specific first.
# Spark's `binaryFile` reader exposes `path`; the polars/duckdb file readers and
# LakeLogic's own file tagging use `file_path` / `_lakelogic_source_file`.
_FILE_PATH_COLUMNS = ("path", "file_path", "_lakelogic_source_file", "_lakelogic_source")


#: Internal: a document's pages as pictures, read beside its text when the file is at hand (a
#: remote file is a local copy only then). Never a column: ``extract_rows`` takes it off the row.
DOCUMENT_PICTURES = "_lakelogic_document_pictures"


def _resolve_row_file_path(row: Dict[str, Any], config: ExtractionConfig) -> str:
    """Return the file path for a row bound for a file provider (pdfplumber/easyocr).

    File providers open a path. Falling back to an empty string when no column
    matched turned every row into ``open('')`` — 90 identical "No such file or
    directory: ''" log lines and a green, empty run. Raising instead makes the
    misconfiguration visible at the first row.
    """
    candidates = []
    prep = getattr(config, "preprocessing", None)
    if prep is not None and getattr(prep, "file_column", None):
        candidates.append(prep.file_column)
    if getattr(config, "text_column", None):
        candidates.append(config.text_column)
    candidates.extend(_FILE_PATH_COLUMNS)

    for col in candidates:
        value = row.get(col)
        if value:
            return str(value)

    raise ValueError(
        f"provider={config.provider!r} needs a file path but none of "
        f"{candidates!r} is populated on the row (columns: {sorted(row)!r}). "
        f"Set extraction.text_column to the column holding the path."
    )


#: What each provider needs and can do, beside its name. ``key_env``: the variable its key comes
#: from (None: the job's own identity, or no key). ``needs``: contract settings it requires.
_PROVIDER_FACTS: Dict[str, Dict[str, Any]] = {
    "openai": {"label": "OpenAI", "key_env": "OPENAI_API_KEY", "reads_images": True},
    "azure_openai": {
        "label": "Azure OpenAI",
        "key_env": "AZURE_OPENAI_API_KEY",
        "needs": ["endpoint"],
        "reads_images": True,
    },
    "anthropic": {"label": "Anthropic", "key_env": "ANTHROPIC_API_KEY", "reads_images": True},
    "google": {"label": "Google Gemini", "key_env": "GOOGLE_API_KEY", "reads_images": True},
    "bedrock": {"label": "AWS Bedrock", "key_env": None, "needs": ["region"], "reads_images": True},
    "vertex_ai": {"label": "Google Vertex AI", "key_env": None, "needs": ["project"], "reads_images": True},
    "xai": {"label": "xAI Grok", "reads_images": True},
    "deepseek": {"label": "DeepSeek", "reads_images": False},
    "qwen": {"label": "Alibaba Qwen", "reads_images": True},
    "mistral": {"label": "Mistral", "reads_images": True},
    "groq": {"label": "Groq", "reads_images": False},
    "together": {"label": "Together AI", "reads_images": False},
    "fireworks": {"label": "Fireworks AI", "reads_images": False},
    "openrouter": {"label": "OpenRouter", "reads_images": True},
    "perplexity": {"label": "Perplexity", "reads_images": False},
    "cerebras": {"label": "Cerebras", "reads_images": False},
    "nvidia": {"label": "NVIDIA NIM", "reads_images": False},
    "huggingface": {"label": "Hugging Face", "reads_images": False},
    "ollama": {"label": "Ollama (self-hosted)", "self_hosted": True, "reads_images": False},
    "azure_ai_foundry": {"label": "Azure AI Foundry", "needs": ["endpoint"], "reads_images": True},
    "databricks": {"label": "Databricks Model Serving", "needs": ["endpoint"], "reads_images": False},
    "openai_compatible": {"label": "OpenAI-compatible API", "needs": ["endpoint"], "reads_images": False},
}

#: LakeLogic's own readers: no model, no key, nothing leaves the platform.
_READER_LABELS = {
    "document": "LakeLogic document reader (text layer + OCR + patterns)",
    "regex": "Patterns over a text column",
    "pdfplumber": "PDF tables (pdfplumber)",
    "rapidocr": "OCR (RapidOCR)",
    "easyocr": "OCR (EasyOCR)",
    "unstructured": "Document parsing (unstructured)",
    "spacy": "Named entities (spaCy)",
    "local": "Local transformers model",
}


def _accepted_settings(pid: str) -> List[str]:
    """The contract settings beside ``model`` this provider reads (``_extra``); nothing else is
    written for it."""
    if pid in OPENAI_COMPATIBLE:
        return ["endpoint", "api_key_env"]
    return {
        "openai": ["endpoint"],
        "azure_openai": ["endpoint"],
        "bedrock": ["region"],
        "vertex_ai": ["project", "region"],
    }.get(pid, [])


def provider_catalogue() -> List[Dict[str, Any]]:
    """Every provider ``extract_row`` accepts, with what it needs - THE list the SaaS reads
    (house rule 6). ``kind`` is ``model`` (sends text or images to a model) or ``reader``
    (LakeLogic's own, no model). ``reads_images``: a scanned page can be sent as an image;
    ``False`` where not established, never guessed True."""
    out: List[Dict[str, Any]] = []
    for pid in _PROVIDER_EXTRACT:
        facts = _PROVIDER_FACTS.get(pid, {})
        key_env = facts.get("key_env", OPENAI_COMPATIBLE.get(pid, (None, None))[1])
        out.append(
            {
                "id": pid,
                "kind": "model",
                "label": facts.get("label", pid),
                "key_env": key_env,
                "needs": list(facts.get("needs", [])),
                "accepts": _accepted_settings(pid),
                "self_hosted": bool(facts.get("self_hosted")),
                "reads_images": bool(facts.get("reads_images")),
            }
        )
    for pid in supported_providers():
        if pid not in _PROVIDER_EXTRACT:
            out.append(
                {
                    "id": pid,
                    "kind": "reader",
                    "label": _READER_LABELS.get(pid, pid),
                    "key_env": None,
                    "needs": [],
                    "self_hosted": True,
                    "reads_images": pid in ("document", "rapidocr", "easyocr"),
                }
            )
    return out


def supported_providers() -> List[str]:
    """Every provider name ``extraction.provider`` accepts: models first, then local readers."""
    local = ["local", "regex", "unstructured", "spacy", *sorted(FILE_PROVIDERS)]
    return list(_PROVIDER_EXTRACT) + [p for p in dict.fromkeys(local) if p not in _PROVIDER_EXTRACT]


#: Errors worth another attempt: rate limits, timeouts, a server or connection failing. A bad
#: key, a missing model or a refused request fails the same way every time - not retried.
_TRANSIENT = (
    "rate limit",
    "ratelimit",
    "429",
    "timeout",
    "timed out",
    "temporarily",
    "overloaded",
    "503",
    "502",
    "500",
    "504",
    "529",
    "connection",
    "unavailable",
    "throttl",
    "too many requests",
    "internal server error",
)


def _is_transient(exc: Exception) -> bool:
    status = getattr(exc, "status_code", None) or getattr(exc, "status", None)
    if isinstance(status, int):
        return status == 429 or status >= 500
    text = f"{type(exc).__name__} {exc}".lower()
    return any(t in text for t in _TRANSIENT)


def _with_retries(config: ExtractionConfig, call: Any) -> Any:
    """``call()`` under the contract's ``retry``: transient errors are tried again with
    exponential (or fixed) backoff, up to ``max_attempts``; anything else raises at once."""
    retry = getattr(config, "retry", None)
    attempts = max(1, int(getattr(retry, "max_attempts", 1) or 1)) if retry else 1
    delay = float(getattr(retry, "initial_delay", 1.0) or 0.0) if retry else 0.0
    exponential = (getattr(retry, "backoff", "exponential") or "exponential") == "exponential"
    for attempt in range(1, attempts + 1):
        try:
            return call()
        except Exception as exc:
            if attempt >= attempts or not _is_transient(exc):
                raise
            wait = delay * (2 ** (attempt - 1)) if exponential else delay
            logger.warning(f"Model call failed ({exc}); attempt {attempt + 1}/{attempts} in {wait:.1f}s")
            time.sleep(wait)


def _fallback_config(config: ExtractionConfig) -> Optional[ExtractionConfig]:
    """The contract with its ``fallback_provider`` / ``fallback_model`` in place, or None."""
    provider = getattr(config, "fallback_provider", None)
    model = getattr(config, "fallback_model", None)
    if not provider and not model:
        return None
    fallback = config.model_copy(
        update={
            "provider": provider or config.provider,
            "model": model or config.model,
            "fallback_provider": None,
            "fallback_model": None,
        }
    )
    if fallback.provider == config.provider and fallback.model == config.model:
        return None
    if fallback.provider not in _PROVIDER_EXTRACT:
        raise ValueError(f"fallback_provider {fallback.provider!r} is not a model provider")
    if fallback.provider != config.provider:
        # Another provider: its own ``fallback_endpoint`` / ``fallback_api_key_env`` /
        # ``fallback_region``, never the primary's address (that sends it to the wrong API).
        data = fallback.model_dump()
        for name in ("endpoint", "api_key_env", "region"):
            data.pop(name, None)
            value = _extra(config, f"fallback_{name}")
            if value:
                data[name] = value
        fallback = type(config)(**data)
    return fallback


def _call_model(config: ExtractionConfig, prompt: str, client: Any = None) -> Dict[str, Any]:
    """One model call with the contract's retries; when the primary still fails, its
    ``fallback_provider`` / ``fallback_model`` once (with the same retries). The result says
    which model answered (``_lakelogic_llm_provider`` / ``_lakelogic_llm_model``) and, after a
    fallback, why (``_lakelogic_llm_fallback_reason``)."""

    def run(cfg: ExtractionConfig, cl: Any) -> Dict[str, Any]:
        if cl is None and cfg.provider in _PROVIDER_INIT:
            cl = _PROVIDER_INIT[cfg.provider](cfg)
        fn = _PROVIDER_EXTRACT[cfg.provider]
        return _with_retries(cfg, lambda: fn(cl, cfg, prompt, cfg.system_prompt))

    try:
        return run(config, client)
    except Exception as exc:
        fallback = _fallback_config(config)
        if fallback is None:
            raise
        logger.warning(
            f"{config.provider}/{config.model} failed ({exc}); using fallback {fallback.provider}/{fallback.model}"
        )
        extracted = run(fallback, None)
        extracted["_lakelogic_llm_fallback_reason"] = f"{config.provider}/{config.model}: {exc}"[:500]
        return extracted


def _extract_via_call(call: Any, config: ExtractionConfig, prompt: str) -> Dict[str, Any]:
    """One model call made by the caller's own transport (``call``), parsed and recorded exactly
    as Core's provider clients are. ``call(messages, config)`` returns ``{"content", "model",
    "provider"?, "prompt_tokens", "completion_tokens", "cost_usd"?}``.

    For a host that already owns keys, allowed models and usage (LakeLogic SaaS routes it
    through its one model gateway): Core still builds the instruction, reads the answer, scores
    it and writes the lineage columns, so a test there gives what a pipeline run gives."""
    messages = []
    if config.system_prompt:
        messages.append({"role": "system", "content": config.system_prompt})
    text = prompt
    if config.response_format == "json":
        text = f"{prompt}\n\nReply with a single JSON object and nothing else."
    messages.append(
        {"role": "user", "content": _openai_content(_DocumentPrompt.of(text, getattr(prompt, "pictures", ())))}
    )
    start = time.perf_counter()
    reply = call(messages, config) or {}
    elapsed_ms = int((time.perf_counter() - start) * 1000)
    extracted = _parse_model_json(str(reply.get("content") or ""))
    tokens_in = int(reply.get("prompt_tokens") or 0)
    tokens_out = int(reply.get("completion_tokens") or 0)
    extracted["_lakelogic_llm_model"] = reply.get("model") or config.model
    extracted["_lakelogic_llm_provider"] = reply.get("provider") or config.provider
    extracted["_lakelogic_llm_prompt_hash"] = _instruction_hash(config)
    extracted["_lakelogic_llm_token_input"] = tokens_in
    extracted["_lakelogic_llm_token_output"] = tokens_out
    extracted["_lakelogic_llm_latency_ms"] = elapsed_ms
    cost = reply.get("cost_usd")
    extracted["_lakelogic_llm_cost_usd"] = float(cost) if cost is not None else _cost_usd(config, tokens_in, tokens_out)
    return extracted


def extract_row(
    row: Dict[str, Any],
    config: ExtractionConfig,
    client: Any = None,
    call: Any = None,
) -> Dict[str, Any]:
    """
    Extract structured data from a single row using the configured LLM.

    One row in, one row out. A contract with ``extraction.line_items`` gives several rows per
    document: use :func:`extract_rows`.

    Steps:
      1. Preprocess (OCR / transcription) if needed
      2. Render prompt template with row data
      3. Call LLM provider
      4. Parse JSON response
      5. Score confidence
      6. Add lineage columns

    Parameters
    ----------
    row : dict
        Input row data.
    config : ExtractionConfig
        Extraction configuration from the contract.
    client : Any, optional
        Pre-initialized provider client.

    Returns
    -------
    dict
        Original row columns + extracted fields + lineage metadata.
    """
    if _line_items(config):
        raise ValueError("extraction.line_items gives one row per item: call extract_rows(), not extract_row()")
    return extract_rows(row, config, client, call)[0]


#: Measured once per document, so on a several-row document they sit on its FIRST row only:
#: summing the column must give what the document cost, not that times its items.
_PER_DOCUMENT_MEASURES = (
    "_lakelogic_llm_token_input",
    "_lakelogic_llm_token_output",
    "_lakelogic_llm_latency_ms",
    "_lakelogic_llm_cost_usd",
)


def _split_line_items(extracted: Dict[str, Any], items: Tuple[List[str], str]) -> List[Dict[str, Any]]:
    """The model's one answer as one row per item, document fields repeated on each.

    A document that lists no items keeps ONE row with its item fields (and number) empty, so it
    is never lost; its missing item fields are what the confidence score then reports."""
    fields, number = items
    base = dict(extracted)
    listed = base.pop("line_items", None)
    if isinstance(listed, dict):
        listed = [listed]
    # An answer that put a lone item's fields beside the document's still names one item.
    beside = {f: base.pop(f, None) for f in fields}
    found = [i for i in (listed or []) if isinstance(i, dict) and any(i.get(f) not in (None, "") for f in fields)]
    if not found and any(v not in (None, "") for v in beside.values()):
        found = [beside]
    if not found:
        return [{**base, **{f: None for f in fields}, number: None}]
    rows = []
    for n, item in enumerate(found, start=1):
        row = {**base, **{f: item.get(f) for f in fields}, number: n}
        if n > 1:
            for k in _PER_DOCUMENT_MEASURES:
                if row.get(k) is not None:  # an unpriced document stays "not measured" on every row
                    row[k] = type(row[k])(0)
        rows.append(row)
    return rows


def extract_rows(
    row: Dict[str, Any],
    config: ExtractionConfig,
    client: Any = None,
    call: Any = None,
    budget: Optional[ModelBudget] = None,
) -> List[Dict[str, Any]]:
    """:func:`extract_row` for any contract: one row per document, or one per item when the
    contract has ``extraction.line_items`` (see :func:`_line_items`). Never an empty list.

    ``budget``: what a model that ``extraction.escalate`` names may still spend."""
    items = _line_items(config)
    if items:
        if config.provider not in _PROVIDER_EXTRACT:
            raise ValueError(
                f"extraction.line_items needs a model: {config.provider!r} reads one value per field, "
                "so it cannot tell a document's items apart"
            )
        if "max_tokens" not in config.model_fields_set:
            config = config.model_copy(update={"max_tokens": _LINE_ITEMS_MAX_TOKENS})
    # Step 1: Preprocess if needed
    row = preprocess_row(row, config)

    # Step 2: Render prompt (local providers may not have a template)
    provider = config.provider
    if config.prompt_template and provider not in ("unstructured", "spacy", "regex"):
        prompt = _render_prompt(config.prompt_template, row)
    elif provider in _PROVIDER_EXTRACT:
        # No template: the contract's own fields ARE the instruction. Sending the bare text
        # gave the model no idea what to return (found on Databricks, 2026-11-04).
        prompt = _fields_prompt(config, str(row.get(config.text_column or "text", "")))
    else:
        # For unstructured/spacy/regex: pass the text column value directly
        text_col = config.text_column or "text"
        prompt = str(row.get(text_col, ""))

    # A scan or photo is SEEN by the model, not only read to it, when the contract says so.
    pictures = row.pop(DOCUMENT_PICTURES, None) or []
    if isinstance(pictures, str):
        pictures = _unpack_pictures(pictures)
    if not pictures and provider in _PROVIDER_EXTRACT and _sends_pictures(config):
        path = next((str(row[c]) for c in _FILE_PATH_COLUMNS if row.get(c)), None)
        pictures = document_pictures(path) if path else []
    has_text = bool(str(row.get(config.text_column or "text") or "").strip())
    if provider in _PROVIDER_EXTRACT and config.preprocessing and not has_text and not pictures:
        # Asked about an empty page, a model answers (and charges) with empty fields or invents them.
        raise ValueError(f"{NO_TEXT_READ} from this document")

    # Step 3: Call provider
    if provider == "regex":
        extracted = _extract_regex(config, prompt, config.system_prompt)
    elif provider == "unstructured":
        extracted = _extract_unstructured(config, prompt, config.system_prompt)
    elif provider == "spacy":
        extracted = _extract_spacy(config, prompt, config.system_prompt)
    elif provider == "local":
        extracted = _extract_local(config, prompt, config.system_prompt)
    elif provider in FILE_PROVIDERS:
        # File-based providers read a PATH, not free text. Using the rendered
        # `prompt` here meant a row from a binary-file source (which has no
        # text column) yielded '' and every file "extracted" nothing while the
        # run still went green. Resolve the real per-row path instead.
        path = _resolve_row_file_path(row, config)
        file_rows = extract_file(path, config, budget=budget) if budget else extract_file(path, config)
        extracted = file_rows[0] if file_rows else {}
    elif provider in _PROVIDER_EXTRACT:

        def ask(what: str) -> Dict[str, Any]:
            # ``call``: the host's own transport (its keys, allowed models, usage and retries).
            return _extract_via_call(call, config, what) if call is not None else _call_model(config, what, client)

        if pictures:
            try:
                extracted = ask(_DocumentPrompt.of(prompt, pictures))
            except Exception as exc:
                # A model that takes no pictures still has the OCR text, when there is any.
                if _is_transient(exc) or str(_setting(config, "send")).lower() != "auto" or not has_text:
                    raise
                logger.warning(f"{provider}/{config.model} did not take the picture ({exc}); sending its text")
                pictures = []
                extracted = ask(prompt)
        else:
            extracted = ask(prompt)
    else:
        raise ValueError(f"Unknown extraction provider: {provider!r}. Supported: {', '.join(supported_providers())}")

    # A reply that is not a complete JSON object gives no field at all. Say so on the row: the
    # empty fields alone looked like a document that states nothing.
    problem = None
    if extracted.pop("_parse_error", None):
        tokens_out = extracted.get("_lakelogic_llm_token_output") or 0
        problem = (
            f"the model's reply was cut off at {config.max_tokens} tokens; raise extraction.max_tokens"
            if tokens_out >= config.max_tokens
            else "the model's reply was not a JSON object"
        )
    extracted.pop("_raw_response", None)
    if not items and _setting(config, "values_as_printed"):
        for f in config.output_schema:
            if f.name in extracted:
                value = _first_item(extracted[f.name])
                if isinstance(value, str):
                    # Before the checks: "2 November 2026" is a date, not a value of the wrong type.
                    value = _as_document_date(value, f.type, _date_order(config))
                    if str(f.type).lower() in ("date", "timestamp"):
                        value = _day_and_month_as_printed(
                            value, _date_order(config), str(row.get(config.text_column or "text") or "")
                        )
                extracted[f.name] = value

    if provider in _PROVIDER_EXTRACT and _date_order(config):
        _put_dates_in_order(extracted, config, str(row.get(config.text_column or "text") or ""))

    # Step 4: Score confidence - each field checked against the document's own text
    source_text = row.get(config.text_column or "text")
    source_text = str(source_text) if source_text not in (None, "") else None
    page_text = source_text or ""
    unclear = _blurred(pictures) if pictures else False
    blurred = _too_blurred_to_check(unclear, page_text)
    if pictures:
        # The model read the picture. OCR's text of a blurred page is what it corrects, so a
        # right value missing from that text must not be scored as invented.
        source_text = None
    if provider in FILE_PROVIDERS and source_text is None:
        source_text = extracted.pop("_lakelogic_document_text", None)
    conf_col = config.confidence.column if config.confidence else "_extraction_confidence"
    results = []
    for one in _split_line_items(extracted, items) if items else [extracted]:
        # The item number is this engine's count, not a value read from the page.
        skip = (set(row) - set(one)) | ({items[1]} if items else set())
        one[conf_col] = 0.0 if problem else _score_confidence(one, config, prompt, source_text, skip)
        checks = field_checks(one, config, source_text, skip)
        if blurred and checks:
            checks = _doubt(checks)
            one[conf_col] = min(one[conf_col], 0.3)
        elif unclear and checks:
            checks = _unconfirmed(checks, one, page_text)
            one[conf_col] = min(one[conf_col], min(c["score"] for c in checks.values()))
        one["_lakelogic_field_confidence"] = json.dumps(checks, sort_keys=True) if checks else None
        if problem:
            one["_lakelogic_errors"] = f"Extraction error: {problem}"
        elif blurred:
            one["_lakelogic_errors"] = TOO_BLURRED

        # Step 5: Merge with original row
        result = {**row, **one}
        result.pop("_confidence", None)
        results.append(result)
    return results


#: The share of fields LakeLogic's own reader must find before a document counts as read.
ESCALATE_BELOW = 0.9


def _escalation(config: ExtractionConfig) -> Optional[Dict[str, Any]]:
    """``extraction.escalate``: the model that reads a document LakeLogic's own reader read badly::

        extraction:
          provider: document          # LakeLogic reads every document first: no model, no cost
          escalate:
            provider: xai
            model: grok-4.5
            below_confidence: 0.9     # share of fields found (the default)
            send: auto                # the picture of a scan or photo; the text of the rest

    None when the contract does not ask."""
    spec = _setting(config, "escalate")
    if not spec:
        return None
    if not isinstance(spec, dict):
        spec = spec.model_dump(exclude_none=True) if hasattr(spec, "model_dump") else {}
    spec = dict(spec)
    if config.provider != "document":
        raise ValueError("extraction.escalate needs provider: document (LakeLogic's own reader reads first)")
    if spec.get("provider") not in _PROVIDER_EXTRACT:
        raise ValueError(f"extraction.escalate.provider must be a model provider, not {spec.get('provider')!r}")
    if not str(spec.get("model") or "").strip() or spec.get("model") == "auto":
        raise ValueError("extraction.escalate.model is required: the model that reads what OCR could not")
    below = float(spec.pop("below_confidence", None) or ESCALATE_BELOW)
    if not 0 < below <= 1:
        raise ValueError("extraction.escalate.below_confidence must be above 0 and at most 1")
    return {"below": below, "settings": spec}


def _reads_by_pattern(config: ExtractionConfig) -> List[Any]:
    """The fields a pattern fills: what a document reading is measured on."""
    patterns = _document_patterns(config)
    return [f for f in config.output_schema if patterns.get(f.name)]


def scores_documents(config: ExtractionConfig) -> bool:
    """Whether the contract asked for a confidence on each document LakeLogic's reader reads."""
    return config.provider == "document" and bool(
        _setting(config, "escalate") or "confidence" in config.model_fields_set
    )


def unreadable_document(file_path: str, config: ExtractionConfig, error: Any) -> Optional[Dict[str, Any]]:
    """The row of a file that could not be read at all: its path, the reason and a confidence of
    0, so it is quarantined by name. Left out of the batch it was one warning in a log, and the
    run said nothing was missing. None when the contract does not score its documents."""
    if not scores_documents(config):
        return None
    column = config.confidence.column if config.confidence else "_lakelogic_extraction_confidence"
    return {
        **{f.name: None for f in config.output_schema},
        **{f.name: str(file_path) for f in config.output_schema if f.name in _FILE_PATH_COLUMNS},
        column: 0.0,
        "_lakelogic_errors": f"Extraction error: {error}"[:500],
    }


def read_nothing(rows: List[Dict[str, Any]], config: ExtractionConfig) -> bool:
    """Whether a document's own contents could not be read: the reading failed, its page is too
    blurred to check, or not one field came out of it. Its FILE then belongs in the landing
    zone's error folder, not with the files that were loaded (``landing_lifecycle``)."""
    names = [f.name for f in config.output_schema if f.name not in _FILE_PATH_COLUMNS]

    def failed(row: Dict[str, Any]) -> bool:
        error = str(row.get("_lakelogic_errors") or "")
        if error.startswith("Extraction error") or error == TOO_BLURRED:
            return True
        return bool(names) and all(row.get(n) is None or str(row.get(n)).strip() == "" for n in names)

    return all(failed(r) for r in rows)


#: How an error starts when the DOCUMENT is at fault: it has no text to read.
NO_TEXT_READ = "no text could be read"


def reader_failures(rows: List[Dict[str, Any]]) -> List[str]:
    """Why the READER failed on these rows, when it was not the document's fault: a model that
    could not be called (a wrong key, a model not allowed, a service that is down) or whose reply
    could not be used. Every document then looks unreadable, so the run must not pass it off as a
    batch of poor documents (``pipeline.runner``)."""
    found = []
    for row in rows:
        errors = [str(row.get("_lakelogic_errors") or "")]
        errors = [e.partition(": ")[2] for e in errors if e.startswith("Extraction error")]
        for attempt in json.loads(row.get("_lakelogic_extraction_attempts") or "[]"):
            errors.append(str(attempt.get("error") or ""))
        # A run that stopped at its own spending limit did what its contract asks.
        found += [e for e in errors if e and not e.startswith((NO_TEXT_READ, LIMIT_REACHED))]
    return found


def _left_empty(row: Dict[str, Any], config: ExtractionConfig) -> frozenset:
    """The fields the contract says a document may leave out (``required: false``, written) that
    came back empty. None of them when NOTHING was read: that is a failed reading, not a document
    with nothing in it."""
    fields = _reads_by_pattern(config)
    empty = {f.name for f in fields if row.get(f.name) is None or str(row.get(f.name)).strip() == ""}
    if len(empty) == len(fields):
        return frozenset()
    return frozenset(
        f.name for f in fields if f.name in empty and "required" in f.model_fields_set and f.required is False
    )


def _score_document(row: Dict[str, Any], config: ExtractionConfig, left_empty: frozenset = frozenset()) -> None:
    """How well LakeLogic's own reader read ONE document: the share of its pattern fields found
    with a value of the right type. A pattern matches text that is on the page, so what can go
    wrong is a field not found. Written only when the contract scores or escalates, so a table
    built before this keeps its columns. ``left_empty``: fields the document does not state and
    need not, which count neither way."""
    fields = [f for f in _reads_by_pattern(config) if f.name not in left_empty]
    if not fields:
        return
    checks: Dict[str, Any] = {}
    for f in fields:
        value = row.get(f.name)
        if value is None or str(value).strip() == "":
            checks[f.name] = {"score": 0.0, "failed": "missing"}
        else:
            ok = _type_ok(value, getattr(f, "type", None))
            checks[f.name] = {"score": 1.0 if ok else 0.0, "failed": None if ok else "type"}
    column = config.confidence.column if config.confidence else "_lakelogic_extraction_confidence"
    row[column] = round(sum(c["score"] for c in checks.values()) / len(checks), 4)
    row["_lakelogic_field_confidence"] = json.dumps(checks, sort_keys=True)


def _escalate_document(
    file_path: str,
    row: Dict[str, Any],
    text: str,
    config: ExtractionConfig,
    spec: Dict[str, Any],
    call: Any = None,
    budget: Optional[ModelBudget] = None,
) -> Dict[str, Any]:
    """The model's reading of a document read below the bar, or LakeLogic's own when the model
    did no better. ``_lakelogic_extraction_attempts`` records both readings either way."""
    column = config.confidence.column if config.confidence else "_lakelogic_extraction_confidence"
    settings = {
        "send": "auto",
        "max_tokens": config.max_tokens,
        "temperature": config.temperature,
        "system_prompt": config.system_prompt,
        "date_order": _date_order(config),
        **spec["settings"],
    }
    model = type(config)(
        **{
            **settings,
            "text_column": "document_text",
            "response_format": "json",
            "values_as_printed": True,
            "output_schema": _reads_by_pattern(config),
            "confidence": config.confidence,
            "retry": config.retry,
        }
    )
    first = {"reader": "document", "confidence": row.get(column)}
    reader = f"{model.provider}/{model.model}"
    if budget is not None and not budget.start():
        row["_lakelogic_extraction_attempts"] = json.dumps([first, {"reader": reader, "error": budget.refusal}])
        row["_lakelogic_errors"] = budget.refusal
        return row
    cost: Optional[float] = 0.0  # a call that failed is not billed
    try:
        source: Dict[str, Any] = {"file_path": str(file_path), "document_text": text}
        if not text.strip() and not _sends_pictures(model):
            raise ValueError(f"{NO_TEXT_READ} from it, and this model is not sent pictures")
        got = extract_rows(source, model, None, call)[0]
        cost = got.get("_lakelogic_llm_cost_usd")
        if str(got.get("_lakelogic_errors") or "").startswith("Extraction error"):
            raise ValueError(str(got["_lakelogic_errors"]).partition(": ")[2])
    except Exception as exc:  # noqa: BLE001 - the first reading stands, and the row says what failed
        logger.warning(f"{file_path}: {reader} could not read it ({exc}); keeping LakeLogic's own reading")
        row["_lakelogic_extraction_attempts"] = json.dumps([first, {"reader": reader, "error": str(exc)[:300]}])
        return row
    finally:
        if budget is not None:
            budget.done(cost)
    for f in model.output_schema:
        # Text, as the patterns give: one column of one batch cannot hold both 31269.0 and "31,269".
        value = got.get(f.name)
        got[f.name] = None if value is None else _as_document_value(str(value), f.type, _date_order(config))
    # Measured as the first reading was, plus the model's own checks: a value not on the page or of
    # the wrong type counts as not read.
    doubted = json.loads(got.get("_lakelogic_field_confidence") or "{}")
    trusted = {
        f.name: (got[f.name] if (doubted.get(f.name) or {}).get("score", 1.0) >= 0.5 else None)
        for f in model.output_schema
    }
    second = {"reader": reader, "confidence": None, "cost_usd": got.get("_lakelogic_llm_cost_usd")}
    # An optional field both readings left empty is not on the document. One reading alone cannot
    # say so (OCR misses a printed value), and on a blurred page neither can two.
    unclear = got.get("_lakelogic_errors") == TOO_BLURRED or any(
        "blurred" in str(c.get("failed")) for c in doubted.values()
    )
    absent = frozenset() if unclear else _left_empty(row, config) & _left_empty(got, config)
    _score_document(trusted, config)
    # Chosen on the fields each found; what only the model saw on a blurred page then counts half,
    # so the document stays below the bar for a person to check.
    better = (trusted[column] or 0) >= (first["confidence"] or 0)
    if absent:
        _score_document(trusted, config, absent)
    half = sum(1 for c in doubted.values() if c.get("score") == 0.5)
    trusted[column] = round((trusted[column] or 0) - 0.5 * half / len(model.output_schema), 4)
    second["confidence"] = trusted[column]
    attempts = json.dumps([first, second])
    if not better:
        # What the model cost is the document's cost, whichever reading is kept.
        kept = {**row, **{k: got[k] for k in _PER_DOCUMENT_MEASURES if k in got}}
        if absent:
            _score_document(kept, config, absent)
            first["confidence"] = kept[column]
            attempts = json.dumps([first, second])
        return {**kept, "_lakelogic_extraction_attempts": attempts}
    out = {
        **row,
        **{f.name: got[f.name] for f in model.output_schema},
        **{k: v for k, v in got.items() if k.startswith("_lakelogic_llm_")},
    }
    out[column] = trusted[column]
    out["_lakelogic_field_confidence"] = json.dumps(
        {
            **json.loads(trusted["_lakelogic_field_confidence"]),
            **{k: v for k, v in doubted.items() if v.get("failed") and v["failed"] != "missing"},
        },
        sort_keys=True,
    )
    out["_lakelogic_extraction_attempts"] = attempts
    if got.get("_lakelogic_errors"):
        out["_lakelogic_errors"] = got["_lakelogic_errors"]
    return out


def extract_file(
    file_path: str,
    config: ExtractionConfig,
    call: Any = None,
    budget: Optional[ModelBudget] = None,
) -> List[Dict[str, Any]]:
    """
    Extract structured data from a file using the configured provider.

    Unlike ``extract_row`` (single row in → single row out), ``extract_file``
    reads an entire file and can return **multiple rows** — for example one
    row per table row in a PDF, or a single row with OCR text from an image.

    Supported providers:
      - ``document``  — any document (PDF incl. scans, image, Word, PowerPoint, Excel) read by
        ``extract_text``, one row per file, each field from its pattern
      - ``pdfplumber`` — PDF table extraction (one row per table row)
      - ``easyocr``   — Image OCR via PyTorch (one row with text)

    Parameters
    ----------
    file_path : str
        Path to the file to extract from.
    config : ExtractionConfig
        Extraction configuration from the contract.
    budget : ModelBudget, optional
        What the run may still spend on ``extraction.escalate``'s model.

    Returns
    -------
    list of dict
        Extracted rows, each containing the output_schema fields
        plus ``_lakelogic_llm_*`` lineage columns.

    Examples
    --------
    PDF table extraction::

        rows = extract_file("invoice.pdf", config)
        df = pl.DataFrame(rows, infer_schema_length=None)

    Image OCR::

        rows = extract_file("receipt.png", config)
        df = pl.DataFrame(rows, infer_schema_length=None)
    """
    return finish_reading(file_path, first_reading(file_path, config), config, call, budget)


def first_reading(file_path: str, config: ExtractionConfig) -> Dict[str, Any]:
    """LakeLogic's own reading of a file: no model, no key, no cost, and JSON values only for a
    ``document``, so a Spark worker can do it (``core.document_batch``). :func:`finish_reading` makes
    the rows of it."""
    from lakelogic.core.synthetic_documents import is_synthetic_document

    spec = _escalation(config)
    rows = _extract_file_rows(file_path, config)
    texts = [row.pop(_READ_TEXT, "") for row in rows]
    if scores_documents(config):
        for row in rows:
            # With a model to ask, a field left empty still counts: the model may see what OCR missed.
            _score_document(row, config, frozenset() if spec else _left_empty(row, config))
    return {"rows": rows, "texts": texts, "synthetic": bool(rows) and is_synthetic_document(file_path)}


def needs_model(reading: Dict[str, Any], config: ExtractionConfig) -> bool:
    """Whether a model is to read this document too: :func:`finish_reading` then opens the file."""
    spec = _escalation(config)
    column = config.confidence.column if config.confidence else "_lakelogic_extraction_confidence"
    return bool(spec) and any(column in row and row[column] < spec["below"] for row in reading["rows"])


def finish_reading(
    file_path: str,
    reading: Dict[str, Any],
    config: ExtractionConfig,
    call: Any = None,
    budget: Optional[ModelBudget] = None,
) -> List[Dict[str, Any]]:
    """The file's rows from its :func:`first_reading`: read again by the contract's model where that
    was below the bar, and named and marked as their file is."""
    spec = _escalation(config)
    rows, texts = reading["rows"], reading["texts"]
    if scores_documents(config):
        column = config.confidence.column if config.confidence else "_lakelogic_extraction_confidence"
        for i, row in enumerate(rows):
            if spec and column in row:
                if row[column] < spec["below"]:
                    rows[i] = _escalate_document(file_path, row, texts[i], config, spec, call, budget)
                else:
                    row["_lakelogic_extraction_attempts"] = json.dumps(
                        [{"reader": "document", "confidence": row[column]}]
                    )
    # A path field with nothing to extract names the file. The extractors give every such field
    # the whole text, so `file_path` ("The document this row was extracted from") held the
    # licence's contents in place of its path.
    patterns = _document_patterns(config) if config.provider == "document" else {}
    path_fields = [
        f.name
        for f in config.output_schema
        if f.name in _FILE_PATH_COLUMNS
        and not patterns.get(f.name)
        and (f.extraction_task or "all").lower() in ("all", "text")
    ]
    for row in rows:
        for name in path_fields:
            row[name] = str(file_path)
    # A document the synthetic seed wrote marks its rows, as a seeded table row is marked.
    if reading["synthetic"]:
        for row in rows:
            row["_synthetic"] = True
    return rows


def _extract_file_rows(file_path: str, config: ExtractionConfig) -> List[Dict[str, Any]]:
    provider = config.provider

    if provider == "pdfplumber":
        return _extract_pdfplumber(file_path, config)
    elif provider == "document":
        return _extract_document(file_path, config)
    elif provider == "rapidocr":
        return _extract_rapidocr(file_path, config)
    elif provider == "easyocr":
        return _extract_easyocr(file_path, config)
    else:
        raise ValueError(
            f"extract_file does not support provider={provider!r}. "
            f"Use extract_row() for text-based providers, or use "
            f"provider='document' (any document, offline), 'pdfplumber' (PDFs), "
            f"'rapidocr' or 'easyocr' (images)."
        )


def extract_batch(
    rows: List[Dict[str, Any]],
    contract: DataContract,
) -> List[Dict[str, Any]]:
    """
    Extract structured data from a batch of rows.

    Returns all rows with extracted fields + confidence scores.
    Quarantine decisions are handled by quality rules in the contract,
    not by the extraction engine.

    Parameters
    ----------
    rows : list of dict
        Input rows.
    contract : DataContract
        Contract with ``extraction`` config.

    Returns
    -------
    list of dict
        Rows with extracted fields + lineage metadata.
        Quality rules (e.g. ``_lakelogic_extraction_confidence >= 0.7``)
        handle quarantine splitting downstream.
    """
    config = contract.extraction
    if config is None:
        raise ValueError("Contract has no extraction config")

    # Initialize client once for the batch
    client = None
    if config.provider in _PROVIDER_INIT:
        client = _PROVIDER_INIT[config.provider](config)

    per_item = _line_items(config) is not None  # a wrong block fails the run, not each row
    budget = ModelBudget(config.max_cost_per_run)
    calls_model = config.provider in _PROVIDER_EXTRACT
    if config.max_rows_per_run and len(rows) > config.max_rows_per_run:
        logger.warning(
            f"Row limit reached ({config.max_rows_per_run}). Stopping at row {config.max_rows_per_run}/{len(rows)}."
        )
        rows = rows[: config.max_rows_per_run]

    def not_read(row: Dict[str, Any], why: str) -> List[Dict[str, Any]]:
        row_copy = dict(row)
        row_copy.pop(DOCUMENT_PICTURES, None)
        conf_col = config.confidence.column if config.confidence else "_lakelogic_extraction_confidence"
        row_copy["_lakelogic_errors"] = why
        row_copy[conf_col] = 0.0
        return [row_copy]

    def read(numbered: Any) -> List[Dict[str, Any]]:
        i, row = numbered
        # A row the limit leaves unread stays, and says so: dropped, it was lost without a word.
        if calls_model and not budget.start():
            return not_read(row, budget.refusal)
        cost: Optional[float] = 0.0
        try:
            if per_item or _setting(config, "escalate"):
                got = extract_rows(row, config, client, budget=None if calls_model else budget)
            else:
                got = [extract_row(row, config, client)]
            cost = got[0].get("_lakelogic_llm_cost_usd", 0.0)  # the document's, on its first row
            return got
        except Exception as exc:
            logger.error(f"Extraction failed for row {i}: {exc}")
            return not_read(row, f"Extraction error: {exc}")
        finally:
            if calls_model:
                budget.done(cost)

    # Only a provider's own API is called several at a time: a local model or parser is one
    # engine in this process.
    at_once = config.concurrency if calls_model else 1
    results = [r for got in in_order(list(enumerate(rows)), read, at_once) for r in got]
    log_spending(budget, config, f"Extraction complete: {len(results)} rows processed")

    return results


def log_spending(budget: ModelBudget, config: ExtractionConfig, done: str) -> None:
    """What a run spent on models, and what of it could not be measured or was not allowed."""
    if budget.unpriced:
        logger.info(
            f"{done}; cost not measured for {budget.unpriced} (no price for the model: set "
            f"input_price_per_million and output_price_per_million). Measured: ${budget.spent:.4f}"
        )
        if budget.limit:
            logger.warning(
                f"max_cost_per_run (${budget.limit:g}) could not be enforced on "
                f"{budget.unpriced} call(s) with no known price"
            )
    else:
        logger.info(f"{done}, total cost: ${budget.spent:.4f}")
    if budget.limit and budget.spent >= budget.limit:
        logger.warning(
            f"Spending limit reached (${budget.spent:.2f} of ${budget.limit:g}): "
            "the documents still to be read by a model were not."
        )
