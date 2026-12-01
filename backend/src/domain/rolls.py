from .inputs import Contract


def manufacture(count: int):
    return [
        {"roll_id": n + 1, "machine": n % 8 + 1, "grade": n // 8 % 5 + 1,
         "cut_tick": n // 13, "width_mm": 620 + (n * 29) % 410}
        for n in range(count)
    ]


def expected_rolls(rolls, request: Contract):
    candidates = [
        (row["cut_tick"], row["roll_id"], row["width_mm"])
        for row in rolls
        if row["machine"] == request.machine and row["grade"] == request.grade
        and request.tick_from <= row["cut_tick"] <= request.tick_through
    ]
    return sorted(candidates)[:request.take]
