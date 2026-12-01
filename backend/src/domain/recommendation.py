def select_candidate(plans):
    selected = min(plans, key=lambda plan: (
        plan["filesort"], not plan["covering"], plan["rows_estimate"] or 0, len(plan["columns"]),
    ))
    reasons = []
    if not selected["filesort"]:
        reasons.append("ordered_index")
    if selected["covering"]:
        reasons.append("covered_projection")
    return {"name": selected["candidate"], "reasons": reasons, "index_columns": list(selected["columns"])}
