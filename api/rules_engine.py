def apply_rules(items, rules, RULES_FIRED):
    # items is a list of dicts: {item_id, score_before, margin, in_stock}
    results = []

    # Pin rules first
    pinned = []
    for rule in rules:
        if rule["action"] == "pin":
            for item in items:
                if eval(rule["when"], {}, item):
                    RULES_FIRED.labels(rule=rule["name"]).inc()
                    item["score_after"] = item["score_before"]
                    item["rules"] = [rule["name"]]
                    pinned.append(item)

    # Boost/Bury rules
    for item in items:
        if any(item["item_id"] == p["item_id"] for p in pinned):
            continue
        score = item["score_before"]
        applied = []
        for rule in rules:
            if rule["action"] in ("boost", "bury") and eval(rule["when"], {}, item):
                RULES_FIRED.labels(rule=rule["name"]).inc()
                w = rule.get("weight", 0.2)
                if rule["action"] == "boost":
                    score *= (1 + w)
                elif rule["action"] == "bury":
                    score *= (1 - w)
                applied.append(rule["name"])
        item["score_after"] = score
        item["rules"] = applied
        results.append(item)

    # Final ordering
    return pinned + sorted(results, key=lambda x: x["score_after"], reverse=True)
