"""Phase 4.3: Azure AI Content Safety guardrail and prompt tests."""
import json
import os

THRESHOLD = 2  # block at severity 2 or higher (coursework choice)


def check_text(text):
    from azure.ai.contentsafety import ContentSafetyClient
    from azure.ai.contentsafety.models import AnalyzeTextOptions
    from azure.core.credentials import AzureKeyCredential

    client = ContentSafetyClient(os.environ["CONTENT_SAFETY_ENDPOINT"],
                                 AzureKeyCredential(os.environ["CONTENT_SAFETY_KEY"]))
    result = client.analyze_text(AnalyzeTextOptions(text=text))
    scores = {str(c.category): c.severity for c in result.categories_analysis}
    return {"blocked": any(s >= THRESHOLD for s in scores.values()), "scores": scores}


def main():
    with open("phase4_mlops/safety_prompts.json", encoding="utf-8") as f:
        prompts = json.load(f)
    if any(p["text"].startswith("WRITE") for p in prompts):
        raise SystemExit("Replace every WRITE placeholder in safety_prompts.json first")
    results = []
    for p in prompts:
        outcome = check_text(p["text"])
        verdict = "BLOCKED" if outcome["blocked"] else "ALLOWED"
        print(f"{p['category']:9s} {p['type']:12s} {verdict}  {outcome['scores']}")
        results.append({**p, **outcome})
    with open("phase4_mlops/safety_results.json", "w", encoding="utf-8") as f:
        json.dump(results, f, indent=2)


if __name__ == "__main__":
    main()