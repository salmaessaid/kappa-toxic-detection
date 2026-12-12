"""Vérification dans Chromium de cinq saisies Streamlit jusqu'au tableau Kibana."""
import argparse
import json
import re
import time
from pathlib import Path
from urllib.error import URLError
from urllib.request import urlopen

from playwright.sync_api import sync_playwright

CASES = {
    "Bienveillant": "I appreciate the patience and care you put into answering my question.",
    "Insultant": "You are an arrogant idiot and your argument is ridiculous.",
    "Menaçant": "I will come after you and make you regret what you said.",
    "Obscène": "This is a fucking mess and I am sick of this bullshit.",
    "Haineux": "People of that religion are disgusting and do not belong in this community.",
}
OUTPUT = Path("models/toxicity_v3-study/deployment-demonstration.json")


def read_document(elasticsearch_url, event_id):
    url = f"{elasticsearch_url}/toxicity-messages/_doc/{event_id}"
    for attempt in range(3):
        try:
            with urlopen(url, timeout=12) as response:
                return json.load(response)["_source"]
        except (TimeoutError, URLError):
            if attempt == 2:
                raise
            time.sleep(1)


def save_results(results):
    OUTPUT.parent.mkdir(parents=True, exist_ok=True)
    OUTPUT.write_text(json.dumps(results, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def result_for(page, streamlit_url, elasticsearch_url, case, comment, version):
    # Partir d'une session neuve garantit que la carte observée correspond à cette saisie.
    page.goto(streamlit_url)
    page.get_by_role("textbox", name="Texte en anglais").fill(comment)
    page.get_by_role("button", name="Analyser le commentaire").click()
    page.get_by_test_id("stText").get_by_text(comment, exact=True).wait_for(timeout=105000)
    card = page.locator(".result-card")
    assert card.get_by_text(f"Prédiction du modèle {version.upper()}", exact=True).is_visible()
    page.get_by_text("Identifiant de l’événement", exact=True).click()
    uuid = re.search(r"\b[0-9a-f-]{36}\b", page.get_by_test_id("stCode").inner_text())
    assert uuid is not None
    event_id = uuid.group(0)
    result = read_document(elasticsearch_url, event_id)
    assert (result["event_id"], result["model_version"], result["text"], result["source"]) == (
        event_id, version, comment, "streamlit",
    )
    label = {"toxic": "Toxique", "non_toxic": "Non toxique"}[result["label"]]
    assert card.get_by_role("heading").inner_text() == label
    assert page.locator(".category-badges span").all_inner_texts() == [
        category.replace("_", " ").capitalize() for category in result["categories"]
    ]
    score = f"{result['toxicity_score']:.3f}".replace(".", ",")
    assert f"{score} / 1" in page.get_by_test_id("stProgress").inner_text()
    return {
        "case": case, "text": comment, "event_id": event_id, "model_version": version,
        "label": result["label"], "categories": result["categories"], "score": result["toxicity_score"],
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--browser", help="Chemin de Chrome, si le Chromium Playwright n’est pas installé.")
    parser.add_argument("--version", choices=("v1", "v2", "v3"), default="v3")
    parser.add_argument("--streamlit", default="http://localhost:8501")
    parser.add_argument("--elasticsearch", default="http://127.0.0.1:9200")
    parser.add_argument("--resume", action="store_true", help="Reprend les résultats Streamlit déjà vérifiés.")
    args = parser.parse_args()

    results = json.loads(OUTPUT.read_text(encoding="utf-8")) if args.resume else []
    assert all(r["model_version"] == args.version and r["text"] == CASES[r["case"]] for r in results)
    submitted = {result["case"] for result in results}
    with sync_playwright() as playwright:
        browser = playwright.chromium.launch(executable_path=args.browser)
        page = browser.new_page(viewport={"width": 1440, "height": 980})
        for case, comment in CASES.items():
            if case in submitted:
                continue
            result = result_for(page, args.streamlit, args.elasticsearch, case, comment, args.version)
            results.append(result)
            save_results(results)
            print(json.dumps(result, ensure_ascii=False), flush=True)
        page.goto(args.streamlit)
        dashboard_url = page.get_by_role("link", name="Ouvrir le tableau de bord Kibana", exact=False).get_attribute("href")
        page.goto(dashboard_url)
        query = page.locator('[data-test-subj="queryInput"]')
        for result in results:
            query.fill(f'event_id : "{result["event_id"]}"')
            query.press("Enter")
            page.get_by_text(result["text"], exact=True).first.wait_for(timeout=45000)
            result["visible_in_kibana"] = True
            save_results(results)
        browser.close()

    print(f"{len(results)} prédictions affichées dans Streamlit et Kibana.", flush=True)


if __name__ == "__main__":
    main()
