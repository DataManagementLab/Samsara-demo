import json
import re
import urllib.error
import urllib.request


QUERY_CATALOG = {
    "red-detect": {
        "label": "Red Cars Detection",
        "description": "Detects and reports all the frames in which a red car appears.",
    },
    "color-detect": {
        "label": "Car Color Detection",
        "description": "Detects the color of all the cars present in the frame.",
    },
    "num2-detect": {
        "label": "Car Number 2 Detection",
        "description": "Detects and reports all the frames in which a car with number 2 appears.",
    },
    "num-detect": {
        "label": "Car Number Detection",
        "description": "Detects the numbers on all cars in the scene.",
    },
    "multi-cars": {
        "label": "Multiple Cars in Frame",
        "description": "Detects the number of cars appearing in a single frame.",
    },
}

FEW_SHOT_PRESET_COUNT = 3
FEW_SHOT_PRESET_ORDER = (
    "red-detect",
    "color-detect",
    "num2-detect",
    "num-detect",
    "multi-cars",
    "obstacle",
)


class ManualPromptGenerationError(Exception):
    def __init__(self, code: str, message: str):
        super().__init__(message)
        self.code = code
        self.message = message


def _normalize_query_id(label: str):
    slug = re.sub(r"[^a-z0-9]+", "-", label.lower()).strip("-")
    if not slug:
        slug = "manual-query"
    return f"manual-{slug[:48]}"


def _extract_json_object(text: str):
    start = text.find("{")
    end = text.rfind("}")
    if start == -1 or end == -1 or end < start:
        raise ValueError("No JSON object found in response content")
    return text[start:end + 1]


class OpenAIManualQueryGenerator:
    def __init__(self, api_key: str, model: str, timeout_seconds: float, preset_prompts: dict[str, str]):
        self.api_key = api_key.strip()
        self.model = model
        self.timeout_seconds = timeout_seconds
        self.preset_prompts = preset_prompts

    @staticmethod
    def _split_preset(entry):
        # prompts.json holds {"naive": ..., "optimized": ...} per query. A plain
        # string is the pre-split shape and stands in for both.
        if isinstance(entry, str):
            return entry, entry

        naive = str(entry.get("naive", "")).strip()
        optimized = str(entry.get("optimized", "")).strip()

        return naive, optimized

    def _build_few_shot_messages(self):
        examples = []
        selected_ids = FEW_SHOT_PRESET_ORDER[:max(0, FEW_SHOT_PRESET_COUNT)]
        for query_id in selected_ids:
            meta = QUERY_CATALOG.get(query_id)
            entry = self.preset_prompts.get(query_id)
            if not meta or not entry:
                continue
            naive, optimized = self._split_preset(entry)
            if not naive or not optimized:
                continue
            examples.append((meta["description"], meta["label"], naive, optimized))

        messages = []
        for description, label, naive, optimized in examples:
            messages.append({
                "role": "user",
                "content": f"Description: {description}",
            })
            messages.append({
                "role": "assistant",
                "content": json.dumps({
                    "label": label,
                    "prompt_naive": naive,
                    "prompt_optimized": optimized,
                }),
            })
        return messages

    def _build_preset_reference_catalog(self):
        catalog = []
        for query_id, entry in sorted(self.preset_prompts.items()):
            meta = QUERY_CATALOG.get(query_id, {})
            naive, optimized = self._split_preset(entry)
            catalog.append({
                "queryId": query_id,
                "label": meta.get("label", query_id.replace("-", " ").title()),
                "description": meta.get("description", ""),
                "prompt_naive": naive,
                "prompt_optimized": optimized,
            })
        return catalog

    def _build_messages(self, description: str):
        rules = (
            "Return a JSON object with exactly three keys: label, prompt_naive and prompt_optimized. "
            "label must be short title case (2-5 words). "
            "Both prompts must be production-ready for a vision LLM that receives one frame at a time, "
            "must force concise outputs, and must disallow extra explanation text. "
            "Prefer deterministic instructions with explicit valid output tokens when possible.\n"
            "\n"
            "The two prompts answer the same question but feed different pipelines, and the "
            "difference is only in what they say when there is nothing worth reporting:\n"
            "- prompt_optimized feeds a pipeline that skips frames. It MUST instruct the model to "
            "return the exact string 'skip' when the subject is absent or only partially visible, "
            "because a downstream counter reads that token and stops calling the model for the next "
            "few frames.\n"
            "- prompt_naive feeds a baseline pipeline that runs the model on every frame and never "
            "skips. It MUST NOT contain the word 'skip' anywhere. Where the optimized prompt says "
            "'skip', this one MUST instruct the model to return the exact string 'empty' instead\n"
            "\n"
            "Apart from that token and the partial-visibility rule, keep the two prompts as close as "
            "possible so the pipelines stay comparable."
            "\n"
            "The answer should be at most one to two tokens (one token is better). If the query asks for an object "
            "of interest, then answer with the word 'found' when the object is there. If the query is more complex and "
            "requires a combination, such as a number and a word, keep the answer as short as possible. At most one to two tokens, but most of the time should be one!"
        )
        preset_reference = json.dumps(self._build_preset_reference_catalog(), ensure_ascii=True)

        return [
            {
                "role": "system",
                "content": (
                    "You design robust traffic-video frame analysis prompts for an OpenAI-compatible vLLM backend. The frames are not from a real traffic scenario, but from a Carrera Hybrid toy track that simulates one; as such, no traffic light or real elements are present. Keep the prompt simple but specific, look at the examples prompts provided for elements that the VLLM should not confuse (such as the color of the track itself or red/white/blue stripes next to the track.)"
                    f"{rules}"
                ),
            },
            {
                "role": "system",
                "content": (
                    "Use the following preset prompt catalog (from prompts.json) as a style and constraint reference. "
                    "Preserve the same level of precision and output strictness when generating new prompts.\n"
                    f"{preset_reference}"
                ),
            },
            *self._build_few_shot_messages(),
            {
                "role": "user",
                "content": (
                    "Create the JSON output for this query description.\n"
                    f"Description: {description}\n"
                    "Output format: {\"label\": \"...\", \"prompt_naive\": \"...\", "
                    "\"prompt_optimized\": \"...\"}"
                ),
            },
        ]

    def generate(self, description: str):
        if not self.api_key:
            raise ManualPromptGenerationError(
                "openai_unavailable",
                "OPENAI_API_KEY is not configured on the server",
            )

        payload = {
            "model": self.model,
            "temperature": 0.1,
            "response_format": {"type": "json_object"},
            "messages": self._build_messages(description),
        }

        request = urllib.request.Request(
            "https://api.openai.com/v1/chat/completions",
            data=json.dumps(payload).encode("utf-8"),
            headers={
                "Content-Type": "application/json",
                "Authorization": f"Bearer {self.api_key}",
            },
            method="POST",
        )

        try:
            with urllib.request.urlopen(request, timeout=self.timeout_seconds) as response:
                raw = response.read().decode("utf-8")
        except urllib.error.HTTPError as exc:
            if exc.code in (401, 403):
                raise ManualPromptGenerationError(
                    "openai_unavailable",
                    "OpenAI authentication failed",
                ) from exc
            raise ManualPromptGenerationError(
                "openai_unavailable",
                "OpenAI request failed",
            ) from exc
        except Exception as exc:
            raise ManualPromptGenerationError(
                "openai_timeout",
                "OpenAI request timed out or network failed",
            ) from exc

        try:
            response_data = json.loads(raw)
            content = response_data["choices"][0]["message"]["content"]
            generated = json.loads(_extract_json_object(str(content)))
        except Exception as exc:
            raise ManualPromptGenerationError(
                "openai_bad_response",
                "OpenAI returned an invalid response payload",
            ) from exc

        label = str(generated.get("label", "")).strip()
        prompt_naive = str(generated.get("prompt_naive", "")).strip()
        prompt_optimized = str(generated.get("prompt_optimized", "")).strip()

        if not label or not prompt_naive or not prompt_optimized:
            raise ManualPromptGenerationError(
                "openai_bad_response",
                "OpenAI returned an empty label or prompt",
            )

        if len(label.split()) < 2 or len(label.split()) > 6:
            raise ManualPromptGenerationError(
                "openai_bad_response",
                "OpenAI returned an invalid label length",
            )

        # The one rule worth enforcing rather than trusting. A naive prompt
        # containing 'skip' is exactly the bug this split exists to fix: MapLLM
        # treats that answer as "no subject", blanks the frame, and the naive
        # panel drops frames it actually processed. Failing here turns a silent
        # regression into a visible generation error the user can retry.
        if "skip" in prompt_naive.lower():
            raise ManualPromptGenerationError(
                "openai_bad_response",
                "OpenAI returned a naive prompt containing 'skip'",
            )

        return {
            "queryId": _normalize_query_id(label),
            "label": label,
            "promptNaive": prompt_naive,
            "promptOptimized": prompt_optimized,
        }
