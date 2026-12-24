# Cost of capital workflow: local run guide

This workflow rebuilds MESSAGE power-plant investment costs with climate-finance-sensitive cost of capital, then clones, solves, and optionally reports SSP scenarios.

One can use a **local ixmp platform**. `message_data` is only needed for the legacy reporting step.

## How to run

From the `message-ix-models` environment:

```bash
# 1. Confirm the local platform, input files, and starting scenarios
mix-models --platform=local coc check

# 2. Import mapped starting scenarios from Excel onto the local platform
python -m message_ix_models.project.investment.load_starting_scenarios

# Import only SSP2, using ssp2_v6_baseline_default.xlsx
python -m message_ix_models.project.investment.load_starting_scenarios ssp2_1000f

# 3. Dry-run the workflow graph
mix-models --platform=local coc run "coc solved" --dry-run

# 4. Build CoC investment costs, clone, and solve
mix-models --platform=local coc run "coc solved"

# Optional: one scenario only
mix-models --platform=local coc run "coc solved ssp2_1000f_locf"

# Optional: resume from a later step (earlier outputs already exist)
mix-models --platform=local coc run --from="inv_cost generated" "coc solved ssp2_1000f_locf"
```

`--platform=local` is the default if you omit it. Use `--platform=ixmp-dev` only when the IIASA database is reachable.

Stop at `"coc solved"` unless `message_data` is installed. Reporting is:

```bash
mix-models --platform=local coc run --from="coc solved ssp2_1000f_locf" "coc reported ssp2_1000f_locf"
```

## What to prepare

### Local ixmp platform

The machine needs a configured `local` platform, Java, GAMS, and a MESSAGE solver. A typical local platform is the ixmp HSQLDB database named `local`.

### Starting-scenario Excel files

The workflow always loads scenarios by **model/scenario name**, not by Excel filename.

Map each Excel dump in `message_ix_models/project/investment/data.py`:

```python
STARTING_SCENARIO_XLSX = {
    "ssp1_1000f": None,  # fill in when the SSP1 dump is available
    "ssp2_1000f": "ssp2_v6_baseline_default.xlsx",
    "ssp3_1000f": None,
    "ssp4_1000f": None,
    "ssp5_1000f": None,
}
```

Put the Excel files in `message_ix_models/data/investment/`, then import every mapped scenario:

```bash
python -m message_ix_models.project.investment.load_starting_scenarios
```

To import only SSP2 from `ssp2_v6_baseline_default.xlsx`:

```bash
python -m message_ix_models.project.investment.load_starting_scenarios ssp2_1000f
```

That writes:

- platform: `local`
- model: `MESSAGEix-GLOBIOM 2.0-M-R12 Investment`
- scenarios: `ssp1_1000f` … `ssp5_1000f`

Unmapped scenarios are skipped. After SSP2 is imported, a single SSP2 run is:

```bash
mix-models --platform=local coc run "coc solved ssp2_1000f_locf"
```

### Other input files

Copy these into `message_ix_models/data/investment/`:

- `Reg_data.xlsx`
- `ICF_R12.xlsx`
- `CarbonEmission.xlsx`
- `Population_WB.xlsx`
- `SSP_scenario/` or `SSP_scenario_new/` containing files named like:
  - `Low_ICF_his_SSP1_Indicators_2020_2100.xlsx`
  - `High_ICF_his_SSP2_Indicators_2020_2100.xlsx`
  - `High_ICF_coc_SSP3_Indicators_2020_2100.xlsx`
  - `Baseline_SSP4_Indicators_2020_2100.xlsx`

The same files may also live under the local data directory `investment/`. `coc check` prints the directory it is using.

### Extra Python packages

The regression and Excel steps need packages that are not all declared by `message-ix-models`:

```bash
pip install linearmodels statsmodels openpyxl
```

`pycountry` is already a package dependency.

## What the workflow does

1. Load the five SSP starting scenarios from the chosen platform.
2. Export original power-plant `inv_cost`.
3. Estimate WACC / climate-finance relationships.
4. Build climate-finance cases `locf`, `hicf_his`, and `hicf_fair`.
5. Project renewable WACC and rewrite `inv_cost`.
6. Clone each SSP into three CoC scenarios, overwrite `inv_cost`, and solve.

That produces 15 solved scenarios, for example `ssp2_1000f_locf`.

## Known blockers besides reporting

- Missing `linearmodels`, `statsmodels`, or `openpyxl`.
- Missing input Excel files listed above.
- Starting scenarios not imported, or imported under a different model/scenario name.
- No GAMS / solver, so `coc solved` cannot finish.
- Local HSQLDB memory: full MESSAGE scenarios are large; the local platform may need a high `-Xmx` setting.
- Legacy reporting still needs `message_data`.
