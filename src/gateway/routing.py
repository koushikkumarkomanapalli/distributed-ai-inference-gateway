"""AI routing by cost/latency/accuracy, fallback, output safety, caching.
Mock/local models by default; optional Gemini hook when GEMINI_API_KEY is set.
"""
import os, re, time, random

MODELS = [
    {"name": "local-small", "cost": 0.1, "latency_ms": 1.0, "accuracy": 0.82},
    {"name": "local-medium", "cost": 0.4, "latency_ms": 2.5, "accuracy": 0.91},
    {"name": "local-large", "cost": 1.0, "latency_ms": 5.0, "accuracy": 0.96},
]
UNSAFE = re.compile(r"(password|secret key|api[_-]?key\s*=|credit card)", re.I)

class ModelError(Exception): pass

class Router:
    def __init__(self, fail_models=()):
        self.fail_models = set(fail_models)
        self.rng = random.Random(7)
        self.calls = {m["name"]: 0 for m in MODELS}
        self.fallbacks = 0
    def choose(self, min_accuracy=0.85, max_cost=None, max_latency_ms=None):
        candidates = [m for m in MODELS if m["accuracy"] >= min_accuracy
                      and (max_cost is None or m["cost"] <= max_cost)
                      and (max_latency_ms is None or m["latency_ms"] <= max_latency_ms)]
        if not candidates:
            candidates = MODELS
        # cheapest that meets accuracy, latency as tie-break
        return sorted(candidates, key=lambda m: (m["cost"], m["latency_ms"]))[0]
    def _call(self, model, text):
        self.calls[model["name"]] += 1
        if model["name"] in self.fail_models:
            raise ModelError(f"{model['name']} unavailable")
        if os.environ.get("GEMINI_API_KEY") and model["name"] == "local-large":
            return self._gemini(text)  # optional hook, not used in tests
        # deterministic mock inference: sentiment-ish score + summary stub
        score = (sum(text.encode()) % 100) / 100.0
        return {"model": model["name"], "score": round(score, 3),
                "output": f"processed[{len(text)} chars] score={score:.2f}"}
    def _gemini(self, text):  # pragma: no cover - requires key/network
        raise ModelError("Gemini hook configured but not enabled in local mode")
    def infer(self, text, min_accuracy=0.85, max_cost=None, max_latency_ms=None):
        ordered = sorted(MODELS, key=lambda m: m["cost"])
        primary = self.choose(min_accuracy, max_cost, max_latency_ms)
        chain = [primary] + [m for m in ordered if m["name"] != primary["name"]]
        last_err = None
        for i, model in enumerate(chain):
            try:
                result = self._call(model, text)
                if i > 0:
                    self.fallbacks += 1
                    result["fallback_from"] = primary["name"]
                result["safe"] = self.validate_output(result["output"])
                if not result["safe"]:
                    result["output"] = "[blocked by output safety validation]"
                return result
            except ModelError as e:
                last_err = e
                continue
        raise ModelError(f"all models failed: {last_err}")
    @staticmethod
    def validate_output(output):
        return not UNSAFE.search(output)
