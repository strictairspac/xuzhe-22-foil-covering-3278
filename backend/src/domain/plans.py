from sqlalchemy import text


INDEXES = {
    "idx_lookup": ("machine", "grade", "cut_tick", "roll_id"),
    "idx_cover": ("machine", "grade", "cut_tick", "roll_id", "width_mm"),
    "idx_width_order": ("machine", "width_mm", "grade", "cut_tick", "roll_id"),
}


def create(connection, rolls):
    connection.exec_driver_sql("DROP TEMPORARY TABLE IF EXISTS foil_cuts")
    definitions = ", ".join(f"KEY {name} ({', '.join(columns)})" for name, columns in INDEXES.items())
    connection.exec_driver_sql(
        "CREATE TEMPORARY TABLE foil_cuts (roll_id integer PRIMARY KEY, machine integer NOT NULL, "
        f"grade integer NOT NULL, cut_tick integer NOT NULL, width_mm integer NOT NULL, {definitions}) ENGINE=InnoDB"
    )
    connection.execute(text(
        "INSERT INTO foil_cuts (roll_id,machine,grade,cut_tick,width_mm) "
        "VALUES (:roll_id,:machine,:grade,:cut_tick,:width_mm)"
    ), rolls)


def inspect(connection, request, name):
    sql = text(
        f"SELECT cut_tick, roll_id, width_mm FROM foil_cuts FORCE INDEX ({name}) "
        "WHERE machine=:machine AND grade=:grade AND cut_tick BETWEEN :tick_from AND :tick_through "
        "ORDER BY cut_tick, roll_id LIMIT :take"
    )
    bindings = request.model_dump()
    row = connection.execute(text("EXPLAIN " + sql.text), bindings).mappings().one()
    result = connection.execute(sql, bindings).all()
    extra = row["Extra"] or ""
    flags = extra.split("; ")
    return {
        "candidate": name, "chosen_key": row["key"], "columns": INDEXES[name],
        "rows_estimate": row["rows"], "access": row["type"],
        "filesort": "Using filesort" in flags, "covering": "Using index" in flags, "extra": extra,
    }, list(map(tuple, result))
