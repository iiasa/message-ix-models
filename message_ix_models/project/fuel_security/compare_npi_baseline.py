"""Compare fuel_security baseline vs NPi2030 (unilateral and bilateral) on localdb.

Usage: python compare_npi_baseline.py [platform]   (default: localdb)
"""
import sys

import ixmp
import message_ix
import pandas as pd

mp = ixmp.Platform(sys.argv[1] if len(sys.argv) > 1 else "localdb")
PAIRS = [("baseline_DEFAULT", "NPi2030"), ("baseline_bilateral", "NPi2030_bilateral")]


def load(name):
    """Load the default version, or report why it can't be loaded (e.g. locked)."""
    try:
        return message_ix.Scenario(mp, "fuel_security", name)
    except RuntimeError as e:
        print(f"{name:22s} CANNOT LOAD: {e}")
        return None


# Which versions are the defaults, and where did they come from?
names = sorted({s for p in PAIRS for s in p})
sl = mp.scenario_list(default=True, model="fuel_security")
sl = sl[sl["scenario"].isin(names)].set_index("scenario")
for name in names:
    row = sl.loc[name] if name in sl.index else {}
    print(f"{name:22s} default v{row.get('version')} "
          f"locked={row.get('is_locked')} lock_date={row.get('lock_date')} created={row.get('cre_date')}")
    s = load(name)
    if s is None:
        continue
    print(f"{name:22s} v{s.version:<4d} fmy={s.firstmodelyear} "
          f"solved={s.has_solution()} created={row.get('cre_date')} "
          f"ann={row.get('annotation')!r}")

for base_name, pol_name in PAIRS:
    b, p = load(base_name), load(pol_name)
    if b is None or p is None:
        print(f"\n=== skip {base_name} vs {pol_name}: one could not be loaded ===")
        continue
    print(f"\n=== {base_name} v{b.version} vs {pol_name} v{p.version} ===")

    # 1. Inputs: NPi policies should show up as extra/different rows here
    for par in ["bound_emission", "tax_emission", "bound_activity_up",
                "bound_activity_lo", "bound_new_capacity_up", "bound_new_capacity_lo",
                "bound_total_capacity_lo", "relation_upper", "relation_lower",
                "initial_activity_up", "initial_new_capacity_up", "demand"]:
        db, dp = b.par(par), p.par(par)
        if db.empty and dp.empty:
            continue
        keys = [c for c in db.columns if c not in ("value", "unit")]
        m = db.merge(dp, on=keys, how="outer", suffixes=("_b", "_p"), indicator=True)
        only_b = (m["_merge"] == "left_only").sum()
        only_p = (m["_merge"] == "right_only").sum()
        both = m[m["_merge"] == "both"]
        changed = (~((both["value_b"] - both["value_p"]).abs()
                     <= 1e-6 * both["value_b"].abs().clip(lower=1))).sum()
        print(f"  {par:26s} rows b/p={len(db)}/{len(dp)}  only_base={only_b} "
              f"only_npi={only_p} changed={changed}")

    # 2. Outputs: emissions and objective
    if b.has_solution() and p.has_solution():
        print(f"  OBJ: base={b.var('OBJ')['lvl']:.6g}  npi={p.var('OBJ')['lvl']:.6g}")
        eb, ep = b.var("EMISS"), p.var("EMISS")
        f = lambda df: (df[(df.node == "World") & (df.emission == "TCE")
                           & (df.type_tec == "all")].set_index("year")["lvl"])
        print(pd.DataFrame({"base": f(eb), "npi": f(ep)}).loc[2025:2060].round(1))
