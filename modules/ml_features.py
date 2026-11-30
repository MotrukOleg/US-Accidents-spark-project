import math

from pyspark.sql import Column, DataFrame, Window, functions as F

ROAD_BOOL = ["Amenity", "Bump", "Crossing", "Give_Way", "Junction", "No_Exit", "Railway",
             "Roundabout", "Station", "Stop", "Traffic_Calming", "Traffic_Signal"]

WEATHER_NUM = ["Temperature(F)", "Humidity(%)", "Pressure(in)", "Visibility(mi)", "Wind_Speed(mph)", "Precipitation(in)"]
TWILIGHT = ["Sunrise_Sunset", "Civil_Twilight", "Nautical_Twilight", "Astronomical_Twilight"]

DESC_PATTERNS = {
    "Desc_Closed": r"clos(ed|ure)",
    "Desc_Blocked": r"block",
    "Desc_Lane": r"\blanes?\b",
    "Desc_Shoulder": r"shoulder",
    "Desc_Ramp_Exit": r"\bramp\b|\bexit",
    "Desc_Slow_Traffic": r"slow traffic|delay|queu|stationary|stop and go",
    "Desc_Serious": r"multi-vehicle|multiple vehicle|overturn|jackknif|serious|fatal|injur",
    "Desc_Hazard": r"fire|spill|hazmat|debris",
}


def normalize_wind_direction(c: Column) -> Column:
    c = F.upper(F.trim(c))
    return (F.when(c.isNull() | (c == "") | (c == "UNKNOWN"), "UNKNOWN")
             .when(c == "CALM", "CALM")
             .when(c.isin("VAR", "VARIABLE"), "VAR")
             .when(c == "NORTH", "N").when(c == "SOUTH", "S")
             .when(c == "EAST", "E").when(c == "WEST", "W")
             .otherwise(c))


def weather_group(c: Column) -> Column:
    w = F.lower(c)
    return (F.when(w.isNull() | (w == "unknown"), "Unknown")
             .when(w.rlike("thunder|t-storm|tornado|funnel|squall"), "Thunderstorm")
             .when(w.rlike("snow|sleet|ice pellets|hail|wintry|freezing rain|freezing drizzle"), "Snow_Ice")
             .when(w.rlike("rain|drizzle|shower"), "Rain")
             .when(w.rlike("fog|mist|haze|smoke|dust|sand|ash"), "Low_Visibility")
             .when(w.rlike("cloud|overcast"), "Cloudy")
             .when(w.rlike("clear|fair"), "Clear")
             .otherwise("Other"))


def street_type(c: Column) -> Column:
    s = F.lower(F.trim(c))
    return (F.when(s.isNull() | (s == ""), "Unknown")
             .when(s.rlike(r"^i-|^i \d|interstate|\bi-\d"), "Interstate")
             .when(s.rlike(r"^us-|^us \d|us highway|us hwy|us route|\bus-\d"), "US_Highway")
             .when(s.rlike(r"expy|expressway|fwy|freeway|tpke|turnpike|tollway|toll rd|beltway|pkwy|parkway"),
                   "Expressway")
             .when(s.rlike(r"^[a-z]{2}-\d|^sr[- ]\d|state route|state hwy|state highway|state road|"
                           r"^route \d|^rte? \d|^hwy|highway|^county road|^cr[- ]\d|^fm[- ]\d"), "Route_Hwy")
             .when(s.rlike(r"\b(ave|avenue|blvd|boulevard)\b"), "Avenue_Blvd")
             .when(s.rlike(r"\b(st|street|rd|road|dr|drive|ln|lane|way|ct|court|cir|circle|pl|place|"
                           r"ter|terrace|trl|trail|pike)\b"), "Local_Street")
             .otherwise("Other"))


def raw_extras(raw_df: DataFrame) -> DataFrame:
    desc = F.lower(F.coalesce(F.col("Description"), F.lit("")))
    cols = [
        F.col("ID"),
        F.col("Source"),
        street_type(F.col("Street")).alias("Street_Type"),
        F.coalesce(F.lower(F.trim(F.col("Street"))), F.lit("unknown")).alias("Street_Norm"),
    ]
    cols += [desc.rlike(p).cast("int").alias(name) for name, p in DESC_PATTERNS.items()]
    direction = F.regexp_extract(desc, r"(northbound|southbound|eastbound|westbound|\bnb\b|\bsb\b|\beb\b|\bwb\b)", 1)
    cols.append(F.upper(F.substring(direction, 1, 1)).alias("Desc_Direction"))
    cols += [F.col(c).isNull().cast("int").alias(f"Missing_{c}") for c in WEATHER_NUM]
    cols += [
        (F.col("Weather_Condition").isNull() | (F.trim(F.col("Weather_Condition")) == "")).cast("int")
        .alias("Missing_Weather_Condition"),
        (F.col("Wind_Direction").isNull() | (F.trim(F.col("Wind_Direction")) == "")).cast("int")
        .alias("Missing_Wind_Direction"),
        F.greatest(*[F.col(c).isNull().cast("int") for c in TWILIGHT]).alias("Missing_Twilight"),
    ]
    return raw_df.select(*cols).dropDuplicates(["ID"])


def engineer_features(df: DataFrame) -> DataFrame:
    two_pi = 2 * math.pi
    is_weekend = F.col("DayOfWeek").isin(1, 7)
    df = (df
          .withColumn("DoW_sin", F.sin(two_pi * (F.col("DayOfWeek") - 1) / 7))
          .withColumn("DoW_cos", F.cos(two_pi * (F.col("DayOfWeek") - 1) / 7))
          .withColumn("Wind_Dir", normalize_wind_direction(F.col("Wind_Direction")))
          .withColumn("Weather_Group", weather_group(F.col("Weather_Condition")))
          .withColumn("Is_Windy", F.lower(F.col("Weather_Condition")).contains("windy").cast("int"))
          .withColumn("Light_Level", F.col("Light_Level").cast("double"))
          .withColumn("HourType", F.concat(F.lpad(F.col("Hour").cast("string"), 2, "0"),
                                           F.when(is_weekend, F.lit("_we")).otherwise(F.lit("_wd"))))
          .withColumn("Month_cat", F.lpad(F.col("Month").cast("string"), 2, "0"))
          .withColumn("Source_Year", F.concat_ws("_", F.col("Source"), F.col("Year").cast("string")))
          .withColumn("Key_Street", F.concat_ws("|", F.col("State"), F.col("Street_Norm")))
          .withColumn("Key_City", F.concat_ws("|", F.col("State"), F.col("City")))
          .withColumn("Key_County", F.concat_ws("|", F.col("State"), F.col("County")))
          .withColumn("Key_Zip", F.col("Zipcode_Base"))
          )
    for c in ROAD_BOOL:
        df = df.withColumn(c, F.col(c).cast("int"))
    return df


def incident_group() -> Column:
    return F.xxhash64(F.round("Start_Lat", 3), F.round("Start_Lng", 3), F.to_date("Start_Time"))


def snapshot_groups(df: DataFrame, minutes: int = 15) -> DataFrame:
    ts = F.unix_timestamp("Start_Time")
    keys = [F.col("Source"), F.round("Start_Lat", 4), F.round("Start_Lng", 4), F.col("Street_Norm"), F.col("Desc_Direction")]
    w = Window.partitionBy(*keys).orderBy(ts, "ID")
    gap = ts - F.lag(ts).over(w)
    df = (df.withColumn("_new", F.when(gap.isNull() | (gap > minutes * 60), 1).otherwise(0))
            .withColumn("_k", F.sum("_new").over(w.rowsBetween(Window.unboundedPreceding, Window.currentRow)))
            .withColumn("Snapshot_Group", F.xxhash64(*keys, F.col("_k")))
            .drop("_new", "_k"))
    g = Window.partitionBy("Snapshot_Group")
    return (df.withColumn("Snapshot_Size", F.count("*").over(g))
              .withColumn("Snapshot_Severities", F.size(F.collect_set("Severity").over(g))))


def is_placeholder_duration(c: Column, value: float = 360.0, tol: float = 0.05) -> Column:
    return F.abs(c - F.lit(value)) <= F.lit(tol)


def clip_and_log(df: DataFrame, bounds: dict, log_cols) -> DataFrame:
    for c, (lo, hi) in bounds.items():
        df = df.withColumn(c, F.least(F.greatest(F.col(c), F.lit(lo)), F.lit(hi)))
    for c in log_cols:
        df = df.withColumn(c, F.log1p(F.col(c)))
    return df


_NULL = "\u0000null"


def _col(name: str) -> Column:
    return F.col(f"`{name}`")


def _as_category(df: DataFrame, name: str) -> Column:
    c = _col(name)
    if dict(df.dtypes)[name] in ("double", "float"):
        c = F.when(~F.isnan(c), c)
    return c.cast("string")


def encode_locations(splits: dict, keys: dict, smoothing: float, fold_col: str = "fold"):
    train = splits["train"]
    classes = sorted(int(r[0]) for r in train.select("Severity").distinct().collect() if r[0] is not None)
    sev_targets = [f"t_sev{c}" for c in classes if c != 2]
    targets = {f"t_sev{c}": ((F.col("Severity") == c).cast("double"), F.col("Severity").isNotNull())
               for c in classes if c != 2}
    targets["t_logdur"] = (F.col("t_logdur").cast("double"), F.col("t_logdur").isNotNull())

    aggs = [F.count(F.lit(1)).cast("double").alias("_n_all")]
    for t, (value, known) in targets.items():
        aggs += [F.sum(known.cast("double")).alias(f"_n_{t}"),
                 F.sum(F.when(known, value).otherwise(F.lit(0.0))).alias(f"_s_{t}")]
    stat_cols = ["_n_all"] + [c for t in targets for c in (f"_n_{t}", f"_s_{t}")]

    per_fold = {r[fold_col]: r.asDict() for r in train.groupBy(fold_col).agg(*aggs).collect()}
    total = {c: sum(r[c] for r in per_fold.values()) for c in stat_cols}
    prior = {t: total[f"_s_{t}"] / total[f"_n_{t}"] for t in targets}
    oof_prior = {}
    for t in targets:
        expr = None
        for k, r in per_fold.items():
            value = F.lit((total[f"_s_{t}"] - r[f"_s_{t}"]) / (total[f"_n_{t}"] - r[f"_n_{t}"]))
            expr = F.when(F.col(fold_col) == k, value) if expr is None else expr.when(F.col(fold_col) == k, value)
        oof_prior[t] = expr

    def smooth(s: Column, n: Column, mean: Column) -> Column:
        return (s + F.lit(smoothing) * mean) / (n + F.lit(smoothing))

    names = list(keys)
    te_cols = [f"TE_{n}_{t}" for n in names for t in sev_targets] + [f"TE_{n}_t_logdur" for n in names]
    cnt_cols = [f"Cnt_{n}" for n in names]
    out = dict(splits)
    for name, col in keys.items():
        k = f"_key_{name}"
        key = F.coalesce(F.col(col).cast("string"), F.lit(_NULL))
        by_fold = train.groupBy(key.alias(k), F.col(fold_col)).agg(*aggs)
        by_key = by_fold.groupBy(k).agg(*[F.sum(c).alias(c) for c in stat_cols])

        tot = by_key.select(k, *[F.col(c).alias(c + "_tot") for c in stat_cols])
        oof = by_fold.join(tot, k).select(
            k, fold_col,
            *[smooth(F.col(f"_s_{t}_tot") - F.col(f"_s_{t}"), F.col(f"_n_{t}_tot") - F.col(f"_n_{t}"), oof_prior[t])
              .alias(f"TE_{name}_{t}") for t in targets],
            F.log1p(F.col("_n_all_tot") - 1).alias(f"Cnt_{name}"))
        out["train"] = out["train"].withColumn(k, key).join(oof, [k, fold_col], "left").drop(k)

        full = by_key.select(k, *[smooth(F.col(f"_s_{t}"), F.col(f"_n_{t}"), F.lit(prior[t])).alias(f"TE_{name}_{t}")
                                  for t in targets],
                             F.log1p(F.col("_n_all")).alias(f"Cnt_{name}"))
        fill = {**{f"TE_{name}_{t}": prior[t] for t in targets}, f"Cnt_{name}": 0.0}
        for s in out:
            if s != "train":
                out[s] = out[s].withColumn(k, key).join(full, k, "left").drop(k).fillna(fill)

    out = {s: d.select(*[_col(c) for c in splits[s].columns], *te_cols, *cnt_cols) for s, d in out.items()}
    return out, te_cols, cnt_cols


def cramers_v(df: DataFrame, pairs: dict) -> dict:
    long = (df.select(F.explode(F.array(*[
                F.struct(F.lit(name).alias("f"), _as_category(df, x).alias("x"), _as_category(df, y).alias("y"))
                for name, (x, y) in pairs.items()])).alias("p"))
              .select("p.f", "p.x", "p.y").dropna())
    cells = long.groupBy("f", "x", "y").agg(F.count(F.lit(1)).cast("double").alias("o"))
    stats = (cells.withColumn("r", F.sum("o").over(Window.partitionBy("f", "x")))
                  .withColumn("c", F.sum("o").over(Window.partitionBy("f", "y")))
                  .groupBy("f").agg(F.sum(F.col("o") * F.col("o") / (F.col("r") * F.col("c"))).alias("s"),
                                    F.countDistinct("x").alias("kx"), F.countDistinct("y").alias("ky"))
                  .collect())
    result = {name: 0.0 for name in pairs}
    for row in stats:
        k = min(row["kx"], row["ky"]) - 1
        if k >= 1:
            result[row["f"]] = math.sqrt(max(row["s"] - 1.0, 0.0) / k)
    return result


def eta(df: DataFrame, groups: dict, target: str) -> dict:
    y = _col(target).cast("double")
    base = df.filter(y.isNotNull() & ~F.isnan(y))
    mean = base.agg(F.avg(y)).first()[0]
    if mean is None:
        return {name: 0.0 for name in groups}
    long = (base.select((y - F.lit(mean)).alias("y"), F.explode(F.array(*[
                F.struct(F.lit(name).alias("f"), F.coalesce(_col(c).cast("string"), F.lit(_NULL)).alias("g"))
                for name, c in groups.items()])).alias("p"))
                .select("p.f", "p.g", "y"))
    stats = (long.groupBy("f", "g").agg(F.count(F.lit(1)).cast("double").alias("n"), F.sum("y").alias("s"),
                                        F.sum(F.col("y") * F.col("y")).alias("q"))
                 .groupBy("f").agg(F.sum("n").alias("n"), F.sum("s").alias("s"), F.sum("q").alias("q"),
                                   F.sum(F.col("s") * F.col("s") / F.col("n")).alias("b"),
                                   F.count(F.lit(1)).alias("k"))
                 .collect())
    result = {name: 0.0 for name in groups}
    for row in stats:
        ss_total = row["q"] - row["s"] ** 2 / row["n"]
        ss_between = row["b"] - row["s"] ** 2 / row["n"]
        if row["k"] >= 2 and ss_total > 0:
            result[row["f"]] = math.sqrt(min(max(ss_between / ss_total, 0.0), 1.0))
    return result
