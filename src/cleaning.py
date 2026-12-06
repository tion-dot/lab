"""Auditable cleaning for contract transactions, with disk spill on full inputs."""
import logging
from pathlib import Path

import duckdb

from .config import AGENCY, COLUMNS, DESCRIPTION, FISCAL_YEAR, KEY, MISSING, MONEY

LOGGER = logging.getLogger(__name__)
CODES = (AGENCY, "award_type_code", "primary_place_of_performance_state_code", "recipient_uei")
COLUMNS_SQL = ", ".join(COLUMNS)
DATES = {"action_date": "DATE", "last_modified_date": "TIMESTAMP"}
TYPES = {**DATES, FISCAL_YEAR: "SMALLINT", MONEY: "DECIMAL(20,2)",
         "number_of_offers_received": "INTEGER"}


class Cleaning:
    def __init__(self, source_sql, scratch):
        self.db = duckdb.connect()
        self.db.execute("SET memory_limit = '3GB'")
        self.db.execute("SET threads = 4")
        self.db.execute("SET preserve_insertion_order = false")
        self.db.execute("SET temp_directory = ?", [Path(scratch).resolve().as_posix()])
        self.name = "source_data"
        self.db.execute(f"CREATE TEMP VIEW {self.name} AS SELECT * FROM {source_sql}")
        self.rows = self.db.execute(f"SELECT count(*) FROM {self.name}").fetchone()[0]
        self.audit = []
        self.missing_by_year = []
        self.outliers = {}

    def record(self, name, changed=0, after=None, **details):
        after = self.rows if after is None else after
        entry = {"stage": name, "before": self.rows, "after": after, "changed": changed,
                 "removed": self.rows - after, **details}
        self.audit.append(entry)
        self.rows = after
        LOGGER.info("%s: до=%s, после=%s, изменено=%s, удалено=%s",
                    name, entry["before"], after, changed, entry["removed"])
        return entry

    def transform(self, name, expressions, condition=None, count_changes=True, materialize=False):
        prior = self.name
        replacements = ", ".join(f"{expression} AS {column}"
                                 for column, expression in expressions.items())
        projection = f"* REPLACE ({replacements})" if replacements else "*"
        where = f" WHERE {condition}" if condition else ""
        changed = 0
        if expressions and count_changes:
            compare = " OR ".join(f"({expression}) IS DISTINCT FROM {column}"
                                  for column, expression in expressions.items())
            changed = self.db.execute(f"SELECT count(*) FROM {prior} WHERE {compare}").fetchone()[0]
        kind = "TABLE" if materialize else "VIEW"
        self.db.execute(f"CREATE TEMP {kind} {name} AS SELECT {projection} FROM {prior}{where}")
        self.name = name
        after = self.db.execute(f"SELECT count(*) FROM {name}").fetchone()[0] if condition else None
        return self.record(name, changed, after)

    def normalize_missing(self):
        escaped = ", ".join("'" + value.replace("'", "''") + "'" for value in MISSING)
        values = {column: f"CASE WHEN upper(trim({column})) IN ({escaped}) "
                          f"THEN NULL ELSE trim({column}) END" for column in COLUMNS}
        return self.transform("normalize_missing", values)

    def cast_types(self):
        prior = self.name
        casts = {column: f"try_cast({column} AS {dtype})" for column, dtype in TYPES.items()}
        failed = " OR ".join(f"({column} IS NOT NULL AND ({expr}) IS NULL)"
                              for column, expr in casts.items())
        count = self.db.execute(f"SELECT count(*) FROM {prior} WHERE {failed}").fetchone()[0]
        entry = self.transform("cast_types", casts, count_changes=False, materialize=True)
        entry["changed"] = self.rows
        entry["parse_failure_rows"] = count
        return entry

    def profile_missing(self):
        counts = ", ".join(f"count(*) FILTER (WHERE {column} IS NULL) AS {column}"
                           for column in COLUMNS)
        cursor = self.db.execute(f"SELECT source_fy, count(*) AS rows, {counts} FROM {self.name} "
                                 "GROUP BY source_fy ORDER BY source_fy")
        names = [item[0] for item in cursor.description]
        self.missing_by_year = [dict(zip(names, row)) for row in cursor.fetchall()]
        return self.record("profile_missing", groups=len(self.missing_by_year))

    def normalize_categories(self):
        translations = {"US-DC": "DC", "WASHINGTON DC": "DC", "D.C.": "DC"}
        state = "primary_place_of_performance_state_code"
        expr = f"upper({state})"
        branches = " ".join(f"WHEN '{old}' THEN '{new}'" for old, new in translations.items())
        values = {column: f"upper({column})" for column in CODES}
        values[state] = f"CASE {expr} {branches} ELSE {expr} END"
        return self.transform("normalize_categories", values)

    def clean_text(self):
        # Remove HTML tags, retain comparisons and text delimited by other angle brackets.
        text = f"regexp_replace({DESCRIPTION}, '</?[A-Za-z][A-Za-z0-9]*(\\s[^<>]*)?\\s*/?>', ' ', 'g')"
        text = f"replace(replace({text}, '&nbsp;', ' '), '&amp;', '&')"
        text = f"trim(regexp_replace({text}, '[[:space:]]+', ' ', 'g'))"
        return self.transform("clean_text", {DESCRIPTION: f"nullif({text}, '')"})

    def validate_domain(self):
        action_fy = "year(action_date) + (month(action_date) >= 10)::INTEGER"
        expressions = {
            FISCAL_YEAR: f"({action_fy})::SMALLINT",
            "number_of_offers_received": "CASE WHEN number_of_offers_received >= 0 "
                                         "THEN number_of_offers_received END",
        }
        condition = (f"{KEY} IS NOT NULL AND contract_award_unique_key IS NOT NULL "
                     "AND action_date BETWEEN DATE '2021-10-01' AND DATE '2026-09-30' "
                     f"AND {action_fy} = source_fy")
        return self.transform("validate_domain", expressions, condition, materialize=True)

    def drop_exact_duplicates(self):
        self.db.execute(f"CREATE TEMP TABLE duplicate_keys AS SELECT {KEY} FROM {self.name} "
                        f"GROUP BY {KEY} HAVING count(*) > 1")
        self.duplicate_keys = self.db.execute("SELECT count(*) FROM duplicate_keys").fetchone()[0]
        if not self.duplicate_keys:
            return self.record("drop_exact_duplicates")
        previous = self.name
        self.db.execute(f"""
            CREATE TEMP TABLE exact_duplicates_removed AS
            SELECT data.* FROM {previous} data ANTI JOIN duplicate_keys USING ({KEY})
            UNION ALL
            SELECT data.* FROM {previous} data SEMI JOIN duplicate_keys USING ({KEY})
            QUALIFY row_number() OVER (PARTITION BY {COLUMNS_SQL} ORDER BY source_order) = 1
        """)
        self.name = "exact_duplicates_removed"
        after = self.db.execute(f"SELECT count(*) FROM {self.name}").fetchone()[0]
        return self.record("drop_exact_duplicates", after=after)

    def deduplicate_keys(self):
        if not self.duplicate_keys:
            return self.record("deduplicate_keys")
        previous = self.name
        self.db.execute(f"""
            CREATE TEMP VIEW deduplicated AS
            SELECT data.* FROM {previous} data ANTI JOIN duplicate_keys USING ({KEY})
            UNION ALL
            SELECT data.* FROM {previous} data SEMI JOIN duplicate_keys USING ({KEY})
            QUALIFY row_number() OVER (
                PARTITION BY {KEY}
                ORDER BY last_modified_date DESC NULLS LAST, action_date DESC, source_order DESC
            ) = 1
        """)
        self.name = "deduplicated"
        after = self.db.execute(f"SELECT count(*) FROM {self.name}").fetchone()[0]
        return self.record("deduplicate_keys", after=after)

    def group_rare_categories(self):
        state = "primary_place_of_performance_state_code"
        self.db.execute(f"CREATE TEMP TABLE frequent_states AS SELECT {state} FROM {self.name} "
                        f"WHERE {state} IS NOT NULL GROUP BY {state} HAVING count(*) >= 50")
        self.db.execute(f"""CREATE TEMP VIEW state_groups AS SELECT data.*,
            CASE WHEN data.{state} IS NULL THEN NULL WHEN frequent_states.{state} IS NULL
            THEN 'OTHER' ELSE data.{state} END AS state_group
            FROM {self.name} data LEFT JOIN frequent_states USING ({state})""")
        self.name = "state_groups"
        changed = self.db.execute(f"SELECT count(*) FROM {self.name} WHERE state_group = 'OTHER'")
        return self.record("group_rare_categories", changed.fetchone()[0])

    def flag_outliers(self):
        q1, q3, mean, std = self.db.execute(
            f"SELECT quantile_cont({MONEY}::DOUBLE, .25), quantile_cont({MONEY}::DOUBLE, .75), "
            f"avg({MONEY}::DOUBLE), stddev_samp({MONEY}::DOUBLE) FROM {self.name}"
        ).fetchone()
        iqr_min = iqr_max = z_min = z_max = None
        if q1 is not None and q3 is not None:
            iqr = q3 - q1
            iqr_min, iqr_max = q1 - 1.5 * iqr, q3 + 1.5 * iqr
        if std and std > 0:
            z_min, z_max = mean - 3 * std, mean + 3 * std
        iqr_flag = f"({MONEY} < {iqr_min} OR {MONEY} > {iqr_max})" if iqr_min is not None else "FALSE"
        z_flag = f"({MONEY} < {z_min} OR {MONEY} > {z_max})" if z_min is not None else "FALSE"
        self.db.execute(f"CREATE TEMP VIEW flagged AS SELECT *, {iqr_flag} AS is_outlier_iqr, "
                        f"{z_flag} AS is_outlier_z FROM {self.name}")
        self.name = "flagged"
        iqr_count, z_count, both, either = self.db.execute("""
            SELECT count(*) FILTER (WHERE is_outlier_iqr),
                   count(*) FILTER (WHERE is_outlier_z),
                   count(*) FILTER (WHERE is_outlier_iqr AND is_outlier_z),
                   count(*) FILTER (WHERE is_outlier_iqr OR is_outlier_z)
            FROM flagged
        """).fetchone()
        self.outliers = {"q1": q1, "q3": q3, "mean": mean, "std": std, "iqr_min": iqr_min,
                         "iqr_max": iqr_max, "z_min": z_min, "z_max": z_max, "iqr": iqr_count,
                         "z": z_count, "both": both}
        return self.record("flag_outliers", either)
