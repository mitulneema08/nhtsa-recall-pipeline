"""Profile NHTSA FLAT_CMPL / FLAT_RCL files (streamed from zip, stdlib only).

Usage: python3 -I profile_flat_files.py <data_raw_dir> <raw_recalls_values.csv> <out.json>
"""
import collections
import csv
import json
import os
import re
import sys
import zipfile

RAW_DIR, RAW_RECALLS_CSV, OUT = sys.argv[1:4]

CMPL_COLS = ["CMPLID", "ODINO", "MFR_NAME", "MAKETXT", "MODELTXT", "YEARTXT", "CRASH", "FAILDATE", "FIRE",
             "INJURED", "DEATHS", "COMPDESC", "CITY", "STATE", "VIN", "DATEA", "LDATE", "MILES", "OCCURENCES",
             "CDESCR", "CMPL_TYPE", "POLICE_RPT_YN", "PURCH_DT", "ORIG_OWNER_YN", "ANTI_BRAKES_YN",
             "CRUISE_CONT_YN", "NUM_CYLS", "DRIVE_TRAIN", "FUEL_SYS", "FUEL_TYPE", "TRANS_TYPE", "VEH_SPEED",
             "DOT", "TIRE_SIZE", "LOC_OF_TIRE", "TIRE_FAIL_TYPE", "ORIG_EQUIP_YN", "MANUF_DT", "SEAT_TYPE",
             "RESTRAINT_TYPE", "DEALER_NAME", "DEALER_TEL", "DEALER_CITY", "DEALER_STATE", "DEALER_ZIP",
             "PROD_TYPE", "REPAIRED_YN", "MEDICAL_ATTN", "VEHICLES_TOWED_YN", "STATE_OF_INCIDENT",
             "VEHICLE_OPERATOR"]
RCL_COLS = ["RECORD_ID", "CAMPNO", "MAKETXT", "MODELTXT", "YEARTXT", "MFGCAMPNO", "COMPNAME", "MFGNAME",
            "BGMAN", "ENDMAN", "RCLTYPECD", "POTAFF", "ODATE", "INFLUENCED_BY", "MFGTXT", "RCDATE", "DATEA",
            "RPNO", "FMVSS", "DESC_DEFECT", "CONEQUENCE_DEFECT", "CORRECTIVE_ACTION", "NOTES", "RCL_CMPT_ID",
            "MFR_COMP_NAME", "MFR_COMP_DESC", "MFR_COMP_PTNO", "DO_NOT_DRIVE", "PARK_OUTSIDE"]

SPECS = {
    "complaints": dict(
        zips=["FLAT_CMPL.zip"], cols=CMPL_COLS, id_col="ODINO",
        dates=["LDATE", "FAILDATE", "DATEA"],
        key=["MAKETXT", "MODELTXT", "YEARTXT", "COMPDESC", "LDATE", "FAILDATE",
             "CRASH", "FIRE", "INJURED", "DEATHS", "MFR_NAME"],
        comp="COMPDESC"),
    "recalls": dict(
        zips=["FLAT_RCL_PRE_2010.zip", "FLAT_RCL_POST_2010.zip"], cols=RCL_COLS, id_col="CAMPNO",
        dates=["RCDATE", "ODATE", "BGMAN", "ENDMAN", "DATEA"],
        key=["MAKETXT", "MODELTXT", "YEARTXT", "COMPNAME", "RCDATE", "ODATE", "BGMAN", "ENDMAN",
             "MFGNAME", "POTAFF", "DO_NOT_DRIVE", "PARK_OUTSIDE"],
        comp="COMPNAME"),
}

OUR_MODELS = ["F-150", "EXPLORER", "ESCAPE", "MUSTANG", "EDGE"]
OUR_YEARS = {str(y) for y in range(2022, 2027)}
DATE_RE = re.compile(r"^(19|20)\d{6}$")


def model_family(m):
    """Map a raw model string to one of our 5 families (loose match), else None."""
    u = m.upper().replace(" ", "")
    if u.startswith("F150") or u.startswith("F-150"):
        return "F-150"
    for fam in ("EXPLORER", "ESCAPE", "MUSTANG", "EDGE"):
        if u.startswith(fam):
            return fam
    return None


def profile(name, spec):
    ncols = len(spec["cols"])
    idx = {c: i for i, c in enumerate(spec["cols"])}
    rows = 0
    field_counts = collections.Counter()
    empty = collections.Counter()
    year_9999 = 0
    date_min = {d: None for d in spec["dates"]}
    date_max = {d: None for d in spec["dates"]}
    date_bad = collections.Counter()
    makes = collections.Counter()
    make_case_variants = collections.defaultdict(collections.Counter)  # upper -> raw spellings
    ford_rows = 0
    ford_ids = set()
    all_ids = set()
    flag_vals = collections.defaultdict(collections.Counter)
    ford_mfr = collections.Counter()
    # Ford, our 5 models, MY2022-2026
    scope_models_raw = collections.Counter()
    scope_comps = collections.Counter()
    scope_ids = set()
    scope_rows = 0
    zipped = unzipped = 0

    for zname in spec["zips"]:
        zpath = os.path.join(RAW_DIR, zname)
        zipped += os.path.getsize(zpath)
        with zipfile.ZipFile(zpath) as zf:
            for info in zf.infolist():
                unzipped += info.file_size
                with zf.open(info) as fh:
                    for raw in fh:
                        line = raw.decode("latin-1").rstrip("\r\n")
                        if not line:
                            continue
                        f = line.split("\t")
                        rows += 1
                        field_counts[len(f)] += 1
                        if len(f) < ncols:
                            f += [""] * (ncols - len(f))
                        g = lambda c: f[idx[c]].strip()

                        for c in spec["key"]:
                            if g(c) == "":
                                empty[c] += 1
                        if g("YEARTXT") == "9999":
                            year_9999 += 1
                        for d in spec["dates"]:
                            v = g(d)
                            if not v:
                                continue
                            if not DATE_RE.match(v):
                                date_bad[d] += 1
                                continue
                            if date_min[d] is None or v < date_min[d]:
                                date_min[d] = v
                            if date_max[d] is None or v > date_max[d]:
                                date_max[d] = v
                        for c in ("CRASH", "FIRE", "INJURED", "DEATHS", "DO_NOT_DRIVE", "PARK_OUTSIDE"):
                            if c in idx:
                                v = g(c)
                                if c in ("INJURED", "DEATHS"):
                                    v = "blank" if v == "" else ("0" if v == "0" else ">0")
                                flag_vals[c][v or "blank"] += 1

                        mk = g("MAKETXT")
                        makes[mk.upper()] += 1
                        make_case_variants[mk.upper()][mk] += 1
                        rid = g(spec["id_col"])
                        all_ids.add(rid)
                        if mk.upper() == "FORD":
                            ford_rows += 1
                            ford_ids.add(rid)
                            mfr_col = "MFR_NAME" if "MFR_NAME" in idx else "MFGNAME"
                            ford_mfr[g(mfr_col)] += 1
                            fam = model_family(g("MODELTXT"))
                            if fam and g("YEARTXT") in OUR_YEARS:
                                scope_rows += 1
                                scope_ids.add(rid)
                                scope_models_raw[(fam, g("MODELTXT"))] += 1
                                scope_comps[g(spec["comp"])] += 1

    return {
        "zipped_bytes": zipped, "unzipped_bytes": unzipped,
        "rows": rows, "dict_cols": ncols,
        "field_count_dist": dict(field_counts.most_common()),
        "distinct_ids": len(all_ids), "id_col": spec["id_col"],
        "date_range": {d: [date_min[d], date_max[d], date_bad[d]] for d in spec["dates"]},
        "null_pct": {c: round(100 * empty[c] / rows, 2) for c in spec["key"]},
        "year_9999_pct": round(100 * year_9999 / rows, 2),
        "flags": {k: dict(v.most_common()) for k, v in flag_vals.items()},
        "top_makes": makes.most_common(15),
        "distinct_makes": len(makes),
        "ford_rows": ford_rows, "ford_row_pct": round(100 * ford_rows / rows, 2),
        "ford_ids": len(ford_ids), "ford_id_pct": round(100 * len(ford_ids) / len(all_ids), 2),
        "ford_spellings": dict(make_case_variants["FORD"]),
        "makes_with_case_variants": {k: dict(v) for k, v in make_case_variants.items() if len(v) > 1},
        "ford_mfr_names": ford_mfr.most_common(10),
        "scope_rows": scope_rows, "scope_ids": sorted(scope_ids),
        "scope_models_raw": [[a, b, n] for (a, b), n in scope_models_raw.most_common(40)],
        "scope_comps": scope_comps.most_common(),
    }


def main():
    raw = collections.defaultdict(dict)
    with open(RAW_RECALLS_CSV, newline="") as fh:
        for r in csv.DictReader(fh):
            raw[r["k"]][r["v"]] = int(r["n"])

    out = {name: profile(name, spec) for name, spec in SPECS.items()}

    # Alignment vs raw_recalls (component sets / campaigns)
    raw_comps = set(raw["component"])
    rcl_comps = {c for c, _ in out["recalls"]["scope_comps"]}
    cmpl_comps = {c for c, _ in out["complaints"]["scope_comps"]}
    out["alignment"] = {
        "raw_make_values": raw["make"], "raw_mfr_values": raw["mfr"], "raw_model_values": raw["model"],
        "raw_comp_count": len(raw_comps),
        "raw_comps_in_rcl_scope": len(raw_comps & rcl_comps),
        "raw_comps_not_in_rcl_scope": sorted(raw_comps - rcl_comps),
        "rcl_scope_comps_not_in_raw": len(rcl_comps - raw_comps),
        "raw_comps_in_cmpl_scope": len(raw_comps & cmpl_comps),
        "raw_comps_not_in_cmpl_scope": sorted(raw_comps - cmpl_comps),
        "cmpl_scope_comp_count": len(cmpl_comps),
        "cmpl_scope_comps_not_in_raw_top": [c for c, _ in out["complaints"]["scope_comps"] if c not in raw_comps][:15],
        # complaints often list several components joined with commas — count rows whose value has a comma
        # outside a known component name
        "rcl_cmpl_top_level_overlap": sorted({c.split(":")[0] for c in rcl_comps} & {c.split(":")[0] for c in cmpl_comps}),
    }
    # Drop large id lists before writing summary but keep counts
    out["complaints"]["scope_id_count"] = len(out["complaints"].pop("scope_ids"))
    out["recalls"]["scope_id_count"] = len(out["recalls"]["scope_ids"])
    with open(OUT, "w") as fh:
        json.dump(out, fh, indent=1)
    print("wrote", OUT)


main()
