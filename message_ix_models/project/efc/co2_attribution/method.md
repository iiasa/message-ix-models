# Attributing China's CO2 reduction to strategies: method specification

Status: sixth version (2026-12-15). The calculator (`attribution.py`) and the
input builder (`build_inputs.py`) in this folder implement it; `README.md` says
how to run them. The grouping decisions listed in the README are still open.

EFC asked how much of China's CO2 reduction on the way to net zero in 2060 comes
from each of five factors: renewable power, electrification, energy efficiency,
non-electric fuel shift, and CCS/CDR. This document specifies how to compute
that from two MESSAGEix scenarios, and how to split the fuel-shift part further
into hydrogen, ammonia and methanol.

The method follows Schreyer et al. 2020 (supplement S17), a paper from the
Potsdam Institute, as adopted with changes by the University of Maryland and
PNNL group in Horowitz et al. 2022 (supplement S1.3). That group's waterfall
figures are the ones EFC refers to. Three extensions are ours and are marked.

Sections 1 to 13 are the method. Section 14 is the contract for the calculator.
The input tables are built by exploration on model dumps (section 15), not from
a fixed recipe.

## 1. What the method does

It is bookkeeping on model results. It does not change or re-run the model.

It compares two states: a baseline scenario and a policy scenario in the same
year. For EFC these are `chn_baseline_sf` and `chn_nz2060_sf`. The difference in
CO2 between them is split into bars that sum exactly to the difference.

- Whatever the baseline already does earns no credit. Solar that is built
  without policy does not appear in the renewables bar.
- A waterfall that starts from a historical year needs one extra bar, "change
  in the baseline": baseline emissions in the target year minus emissions in
  the start year.
- The first year with a result is 2030, the first model year of the policy
  scenario. Its earlier years are empty and must not be read as zero emissions.

The result says which changes in the energy system account for the difference.
It does not say what would happen if one strategy were removed.

## 2. Accounting basis

**Territory.** China is the model region `R12_CHN`. International bunkers are
left out: the model books them on a global region and has no China share. This
follows national inventory practice, where international bunkers are a memo
item outside the national total.

**Carbon is charged to the user.** The model books carbon at the border: in at
extraction or import, out at export or storage. To say who emits, this method
books the same carbon at the plant or device that uses the fuel. The two
bookings give the same national total. Three rules make that hold:

1. *A fuel carries its own carbon.* The intensity of a produced fuel (methanol,
   oil products) includes all fossil carbon that entered its plant and was not
   stored: what the plant emits and what stays in the product. Whoever uses
   the fuel, as fuel or as feedstock, is charged for both.
2. *An imported fuel carries its carbon content* and nothing else. Emissions of
   producing it stay with the region that made it. Imports are therefore
   already inside the emissions of their users, and no import line exists.
3. *Carbon in exported fuels is deducted*, once, in a trade line (section 8).
   For exported fossil methanol this cancels the product carbon charged under
   rule 1, so that only the plant's emissions stay in China. For exported
   methanol made from biomass or air-captured CO2 nothing was charged, so the
   deduction is a net negative entry for China. Methanol made from captured
   fossil CO2 nets to zero, because the plant that released the CO2 stays
   charged. The model books all of this the same way.

**Gross emissions, capture and removals are kept apart.**

| Item | Treatment |
|---|---|
| Fossil CO2 emitted | gross emissions |
| Fossil CO2 captured at a plant and stored | lowers the emissions of that plant; shown as "of which capture" |
| Solid carbon stored from gas pyrolysis | lowers the emissions of the hydrogen plant, like stored CO2; memo of solid carbon |
| Process CO2 captured at kilns and stored | capture; part of EFC's fifth factor |
| Biogenic or air-captured CO2 stored | removal by technology |
| Land-use carbon, net | land-use part of the fifth factor |
| CO2 captured and used to make methanol | neither capture nor removal; the methanol carries no carbon charge from it |

Removals are read from what enters storage, by origin of the CO2, not from the
capture plants, because part of what is captured is used and not stored. The
model credits 0.99 of what is stored.

Capture is not removal. Cement in the model does not take CO2 from the air; a
kiln with capture emits less. Avoided and removed tonnes are never added into
one number without the parts being shown.

## 3. The identity

For each service `s`, emissions are

```
E = sum over s of   D[s] × sum over g of ( u[s,g] × J[s,g] )

J[s,g] = sum over c of ( e[s,g,c] × CI[c] )  −  k[s,g]
```

| Symbol | Meaning |
|---|---|
| `D[s]` | amount of service `s` delivered: useful energy, tonnes of product, passenger-km |
| `u[s,g]` | share of service `s` delivered by group `g`; the shares sum to 1 |
| `e[s,g,c]` | amount of carrier `c` that group `g` uses per unit of service it delivers |
| `CI[c]` | CO2 per unit of carrier `c` |
| `k[s,g]` | fossil CO2 captured at the user and stored, per unit of service |
| `J[s,g]` | emission of group `g` per unit of service |

**Services** are:

- the model's energy demands: industrial heat, specific electricity uses, heat
  and appliances in buildings, freight and passenger transport, and the
  remaining small energy uses;
- process heat for cement, aluminium, chemicals and refineries, which the model
  supplies through furnaces by fuel;
- materials: steel, clinker and cement, aluminium, plastics, nitrogen
  fertiliser, and ammonia and methanol where they are used as feedstock;
- direct air capture;
- one export service for each exported product (steel, aluminium, fertiliser,
  methanol, oil products, electricity). Production for export has no domestic
  demand, so it is a service of its own. Only a change in the amount exported
  is trade; making the exported product more cleanly is credited like any other
  production.

**Groups** are what a service can switch between.

- For energy services and process heat a group is a carrier: all technologies
  that deliver the service mainly with electricity form one group, those using
  gas another. A change of technology inside a group (resistance heater to heat
  pump) changes the group's `e`. A coal furnace replaced by a gas, electric or
  hydrogen furnace at a cement kiln is a switch.
- For steel a group is a production route: blast furnace, scrap electric arc
  furnace, gas-based direct reduction, hydrogen-based direct reduction.
  Intermediate steps belong to their route. A route's input coefficients are
  constant over time in the model, so change in steel is change of route.
- For steel, aluminium, plastics and cement, imports are a group with no
  inputs. A rise in the import share is a switch labelled trade. Ammonia and
  methanol are carriers: their imports enter through the import share of the
  carrier (section 5), with their carbon content, and never as a group.
- A capture add-on is not a group. Its captured CO2 is the `k` of the group it
  is fitted to, and its energy use is part of that group's `e`.

**Carriers** are pools of one commodity that are supplied differently. Methanol
used as fuel and methanol used as feedstock are two carriers where the model
feeds them from different plants.

- *Direct fuels* (coal, gas, crude oil, biomass) have no carrier inputs. Their
  CO2 is the carbon content of the domestic supply plus the emissions of
  extraction and fuel transport. Biomass has zero content.
- *Produced carriers* (electricity, hydrogen, ammonia, methanol, oil products,
  district heat) are made from other carriers. **Fuel carbon reaches a produced
  carrier only through its inputs.** Its own direct CO2 is what does not come
  from an input (for example process emissions), minus the fossil CO2 and the
  solid carbon it stores. It is negative for a plant with capture. Refineries
  are the route for oil products.

For carrier `k`, per unit delivered to its users:

```
d'[k]   = ( direct_co2[k] + imports[k] × import_content[k] ) / delivered[k]
A'[k,j] = ( amount of carrier j taken to make k ) / delivered[k]

CI[k] = d'[k] + sum_j A'[k,j] × CI[j]          that is     CI = L × d',  L = (1 − A')^-1
```

solved for all carriers together, because carriers feed each other: power
plants can burn hydrogen or methanol.

The delivered amount of a carrier is everything its users take, imports
included: services and the making of other carriers. With these definitions the
identity reproduces the CO2 of the tables exactly; section 14 tests it.

Two rules for the mapping follow from this:

- A plant with two outputs splits its inputs and its CO2 between them in
  proportion to their energy content unless the mapping states another rule.
- A technology that can use two carriers in place of each other (a hybrid
  vehicle, a boiler on a gas and hydrogen blend) is divided between the two
  carrier groups: each part delivers a share of the service equal to its share
  of the energy input, and takes only its own carrier. Otherwise the arrival of
  a new carrier inside an old group would be read as a change of efficiency,
  with the grid credited for cleaning it. Hydrogen blended into gas is counted
  at the user as hydrogen, not as an input to gas.

**Extension 1 (ours): the service level.** The source formulas work on final
energy. Replacing a gas boiler by a heat pump cuts final energy by a factor of
about three, which on final energy looks like efficiency. The sources correct
this with fixed factors for transport only (Schreyer: 3 for all transport;
Horowitz: 2.09 for battery and 1.55 for fuel-cell vehicles). Measuring the
share on the service delivered makes the correction follow from the model's own
coefficients, in every sector.

**Extension 2 (ours): routes and imports for materials.** The sources have no
materials sector detail.

## 4. The order and the bars

Start from the baseline and change one quantity at a time to its policy value.
The drop in emissions at each step is a bar. Subscript 1 is the baseline, 2 the
policy scenario.

| Step | Bar | Formula, per service |
|---|---|---|
| 1 | Demand | `(D1 − D2) × sum_g( u1 × J1 )` |
| 2 | Efficiency | `D2 × sum_g( u1 × sum_c( (e1 − e2) × CI1 ) )` |
| 3 | Cleaner carriers | `D2 × sum_g( u1 × sum_k( e2[k] × (CI1[k] − CI2[k]) ) )`, `k` over produced carriers |
| 4 | Switch | `D2 × sum_g( (u1 − u2) × J*[g] )`, where `J*` uses `e2`, policy intensity for produced carriers, baseline intensity for direct fuels, and `k1` |
| 5 | Fuel supply | `D2 × sum_g( u2 × sum_f( e2[f] × (CI1[f] − CI2[f]) ) )`, `f` over direct fuels |
| 6 | Capture at the user | `D2 × sum_g( u2 × (k2 − k1) )` |

- **Demand**: less of the service, valued at baseline technology and intensity.
  For an export service this is the change in the amount exported.
- **Efficiency**: a group delivers the service with less input, valued at
  baseline intensity. Heat pumps replacing resistance heaters are here.
- **Cleaner carriers**: electricity, hydrogen, ammonia, methanol, oil products
  and heat are made with less CO2, weighted by baseline shares. Section 5
  divides this bar among the carriers.
- **Switch**: the service moves between groups. Section 6 divides it.
- **Fuel supply**: the carbon content and upstream emissions of direct fuels
  change, for example less lignite in the coal pool. The same change
  also reaches users through produced carriers in step 3; section 5 puts both
  under this name.
- **Capture at the user**: fossil CO2 captured at an industrial plant and
  stored.

The steps sum exactly to `E1 − E2`. Checked numerically on 3,000 random pairs
of states; the largest relative error was 4e-12.

**The order is a convention.** Emissions are a product, so part of the
reduction exists only because two changes happen together: energy that was
saved would also have been cleaned. That part has no single owner, and the
order assigns it. Demand and efficiency are valued as if nothing else had
changed; switching is valued as if the carrier were already at its policy
intensity. Schreyer et al. justify the order as cheapest strategies first.

A four-quantity example shows the size of the effect. Final energy 100 → 80,
electricity share 0.3 → 0.6, electricity intensity 150 → 10, other intensity
70 → 40; emissions fall by 7,640.

| | Final energy | Electricity intensity | Electricity share | Other intensity |
|---|---|---|---|---|
| Order used here | 1,880 | 3,360 | 1,440 | 960 |
| Reversed order | 440 | 8,400 | −3,300 | 2,100 |

Averaging over all orders (the Shapley value, shown equal to Sun's method by
Ang, Liu & Chew 2003) removes the dependence. It was rejected: an averaged bar
answers no single question, and in this example electrification averages to
−730 although the policy grid is clean. Albrecht et al. 2002 describe the
ordered method as path dependent; that is accepted here and stated with the
results.

One difference from the sources inside the same order: a switch is valued
against the groups it displaces, not against the average of all non-electric
fuels.

**A switch bar can be negative in an early year.** If the policy grid in 2030
is still dirtier per unit of service than the fuel it replaces, electrifying
adds emissions in that year, and the bar says so.

## 5. Dividing the cleaner-carriers and fuel-supply bars

The change in the intensities splits exactly into contributions of each
carrier's own row:

```
CI1 − CI2 = L1 × R,        R[k] = d'1[k] − d'2[k] + sum_j ( A'1[k,j] − A'2[k,j] ) × CI2[j]
```

`R[k]` is the change in what one unit of carrier `k` takes and emits directly,
with its inputs valued at policy intensities. `L1` passes it on to every
carrier made from `k` in the baseline. In step 3, the part of the bar that
starts in row `r` is `( sum_k w[k] × L1[k,r] ) × R[r]`, with `w[k]` the weight
of carrier `k` in step 3. In step 5 a direct fuel `f` has `CI1 − CI2 = R[f]`.

**Each row has three causes.** With `q` the imported share of the carrier,
`m_s = ( direct_co2_s + sum_j amount_s[j] × CI2[j] ) / ( delivered_s − imports_s )`
the CO2 of one unit made in China in scenario `s` with inputs at policy
intensities, and `i_s` the import content:

```
R = (q2 − q1) × (m1 − i1)     import share
  + (1 − q2) × (m1 − m2)      own production
  + q2 × (i1 − i2)            content of imports
```

Production that moves abroad is valued at what it emitted in the baseline, and
only what is still made in China is credited for being made more cleanly. The
other order would let a small clean plant that remains in China be credited
with cleaning all of the baseline production.

| Cause | Label |
|---|---|
| own production, electricity row | **power decarbonisation**, including what reaches users through hydrogen, ammonia or methanol that the baseline already made with electricity |
| own production, row of hydrogen, ammonia, methanol, oil products or heat | **cleaner hydrogen** and so on |
| own production and content of imports, row of a direct fuel | **fuel supply** |
| import share, any row | **trade** |
| content of imports, produced carrier | **trade** |

The import-share term is what keeps leakage out of the other labels. If China
makes 100 units of methanol from coal in the baseline (2.5 per unit, of which
1.0 is the carbon in the product) and imports all of it in the policy scenario
(1.0 per unit), China's emissions fall by 150 and the whole 150 is trade, not
cleaner methanol. If instead half is imported and the domestic plants improve
to 2.0, the reduction of 100 is 75 trade and 25 cleaner methanol. If 99% is
imported and the remaining 1% is made with no emissions, the reduction of 151
is 148.5 trade and 2.5 cleaner methanol.

A carrier that changes what it is made from is credited in its own row.
Hydrogen moving from coal gasification to electrolysis is cleaner hydrogen.
The clean electricity the electrolyser uses enters through the low policy
intensity, in the same way that newly electrified demand is credited to
electrification and not to the grid. Crediting the grid for new electrolysis
instead would require valuing it at the baseline grid. With an electrolyser
using 1.5 units of electricity per unit of hydrogen, a baseline grid at 150, a
policy grid at 10 and a displaced fuel emitting 60 per unit of hydrogen, the hydrogen bar would be
60 − 225 = −165 per unit and the grid bar +210, against +45 and 0 here.

**Power decarbonisation by source.** The own-production term of the
electricity row is divided among generation sources. For source `j` in
scenario `s`, with its inputs valued at policy intensities:

```
f_s[j] = ( co2_s[j] + sum_c input_s[j,c] × CI2[c] ) / generation_s[j]
G_s    = total generation_s / ( delivered_s − imports_s )
sh_s[j] = generation_s[j] / total generation_s
m_s    = G_s × sum_j sh_s[j] × f_s[j]
```

`co2[j]` is the source's CO2 that does not come from an input, minus what it
stores. A source absent in one scenario takes its `f` from the other.
Electricity that the power system takes itself (storage, own use) is not an
input of any source; with `o_s` that amount per unit of domestic electricity
delivered, times `CI2` of electricity, `m_s = G_s × sum_j sh_s[j] × f_s[j] + o_s`.
Then

```
m1 − m2 = G2 × sum_j sh2[j] × ( f1[j] − f2[j] )          within a source
        + G2 × sum_j ( sh1[j] − sh2[j] ) × f1[j]         change of mix
        + ( G1 − G2 ) × sum_j sh1[j] × f1[j] + (o1 − o2) losses and storage
```

- *Within a source*: capture retrofits and plant efficiency, credited to the
  category of the source.
- *Change of mix*: credited to the sources that gain share, by the pairing
  rule of section 6 applied to `sh` and `f1`.
- *Losses and storage*: more or less generation is needed per unit delivered.
  Storage is not a source; it appears only here.

Categories: renewables (wind, solar, hydro, geothermal, biomass), nuclear,
fossil with capture, unabated fossil. Each term is scaled by `(1 − q2)` and by
the weight of the electricity row, so the categories sum to the
power-decarbonisation bar. Horowitz et al. split by the change in generation of
renewables and of capture plants only.

EFC's name for the factor is "renewable power decarbonisation". It is reported
under that name with the categories visible, since nuclear and capture are part
of it.

**Memo line.** Because hydrogen, ammonia and methanol depend on the clean grid,
the results carry a memo outside the bars: the electricity used in the policy
scenario to make them, and its share of generation, by year.

**Extension 3 (ours): every carrier has a cleaner-production term.** Horowitz
et al. add hydrogen to Schreyer's formulas with a switch term only, valued at
the grid's intensity. Their bars then miss the total by
`FE2 × [ b1 × CIh2,1 − b2 × CIh2,2 + (b2 − b1) × CIel,2 ]`, with `b` the hydrogen
share of final energy.

## 6. Dividing the switch bar

Within a service some groups lose share and some gain. Each gaining group is
taken to displace the losing groups in proportion to their losses. For a
gaining group `g` and a losing group `l`:

```
switch from l to g = D2 × (u2[g] − u1[g]) × ( u1[l] − u2[l] ) / (total share lost) × ( J*[l] − J*[g] )
```

The pairs sum to the switch bar. The proportional pairing is an assumption: the
model does not say which technology replaced which.

Each pair is labelled by the group that gains, except that a pair with an
imports group on either side is trade: production that comes back to China is a
trade effect just as production that leaves.

| Gaining group | Label |
|---|---|
| electricity | electrification |
| hydrogen, ammonia, methanol | fuel shift, by carrier |
| gas, biomass, district heat or another fuel | fuel shift, other fuels |
| a steel route | the label given to the route in the mapping (scrap electric arc furnace: electrification; hydrogen direct reduction: fuel shift, hydrogen; gas direct reduction: fuel shift, other fuels) |
| imports of a material | trade |

**Production and use of a carrier.** A carrier's abatement is credited once:

| Case | Bar |
|---|---|
| The baseline already uses the carrier and it is now made with less CO2 (ammonia for fertiliser, methanol for chemicals) | cleaner carrier (section 5) |
| A service newly uses the carrier (hydrogen in steel, industrial heat and kilns; hydrogen and methanol in aviation) | switch, valued at the carrier's policy intensity |

A carrier the baseline does not use has no cleaner-carrier bar, because that
bar is weighted by baseline shares.

**By production route.** Each switch to a carrier can be divided over the
routes that make the carrier, giving a table of use by production route. How
the displaced fuel is spread over the routes is a choice best made with real
tables in hand; the table is produced with the results and is not part of the
calculator.

## 7. Edge rules

- A group that delivers nothing in one scenario has no `e` there: the other
  scenario's `e` is used. Its `k` there is zero, so capture on a route that is
  new in the policy scenario is in the capture bar, and the switch to it is
  valued without the capture.
- A service with zero demand in the baseline takes the policy shares and inputs
  as its baseline ones, with `k1` zero. Its difference then sits mainly in the
  demand bar and in the cleaner-carriers bar, with opposite signs: the electricity of
  direct air capture is first valued at the baseline grid and then cleaned.
- A service with zero demand in the policy scenario takes the baseline shares,
  inputs and capture as its policy ones; its whole difference is in the demand
  bar. A service with zero demand in both scenarios has all bars zero.
- A service can carry a `factor` (direct air capture: the fifth factor, part
  "removed by technology"). All its bars are then reported under that factor
  and are left out of the splits of sections 5 and 6, so that no other factor
  is credited for cleaning emissions that never occurred. A service without a
  `factor` follows the normal mapping even if its baseline demand is zero.
- An export service has its demand bar reported as trade. Its other bars
  follow the normal mapping. An export with zero baseline demand has all its
  bars reported as trade and is left out of the splits, for the same reason as
  a service with a `factor`.
- A carrier with nothing delivered in one scenario takes the other scenario's
  `direct_co2`, inputs, imports and import content per unit delivered. A
  carrier delivered in neither scenario is ignored. A carrier without imports
  in one scenario takes the other scenario's import content; if neither
  imports, the content is zero. A carrier that is entirely imported in one
  scenario takes the other scenario's domestic recipe for `m`; if it is
  entirely imported in both, `m` is zero.
- If electricity has no domestic generation in one scenario, the power split
  takes `G`, `sh` and `f` from the other; if in neither, there is no split.
- If no group loses share in a service, there is no switch.
- Output that no user takes (the model makes coke and refinery streams that nothing uses) is
  not charged to any group. Its emissions are a line of their own.
- A scenario-year with no activity at all is an error, not a zero.

## 8. Items outside the identity

Each is computed on its own and shown as its own line. Every line and every
process row is given per scenario as its contribution to China's CO2: positive
if it adds, negative if it takes away. Its bar is baseline minus policy.

| Line | Value per scenario | Sign | Placed in |
|---|---|---|---|
| Process CO2 | gross process CO2 of clinker, aluminium anodes, limestone in steel | + | efficiency, see below |
| Process CO2 captured | CO2 captured at kilns and stored | − | fifth factor, part "captured" |
| Stored biogenic CO2 | biogenic CO2 entering storage | − | fifth factor, part "removed by technology" |
| Stored air-captured CO2 | air-captured CO2 entering storage | − | fifth factor, part "removed by technology" |
| Land-use carbon | net land-use CO2 | either | fifth factor, part "land use" |
| Carbon in exported fuels | carbon content of exported methanol, oil products and crude | − | trade |
| Carbon stored in products | carbon embedded in plastics | − | products |
| Unused output | emissions of making output nobody uses | + | shown alone |
| Gap | total CO2 minus everything else | either | shown, never spread |

**Production moved abroad.** When a material is imported instead of made in
China, or exported less, the process heat and the process CO2 of making it fall
too. Without a rule that fall would read as lower demand, which is efficiency.
A process-heat service or a process row can name the material it serves. For
that material, with `D` the domestic demand, `q` the share of it that is
imported and `Ex` the amount exported:

```
P1 = D1 × (1 − q1) + Ex1                       made in China in the baseline
X  = D2 × (q2 − q1) + ( Ex1 − Ex2 )            production moved abroad
h1 = (baseline heat delivered, or baseline gross process CO2) / P1

trade part of the demand bar of the heat service = h1 × X × J1
trade part of a process CO2 bar                  = h1 × X
```

`J1` is the baseline emission per unit of heat of that service. The rest of
the bar stays in efficiency. If `P1` is zero the trade part is zero. The trade
part can be larger than the bar or of opposite sign, for example when demand
for the material rises while imports rise faster; both parts are shown.

**Carbon in exported fuels** is a reduction in China's account and not for the
world: the carbon is emitted where the fuel is burned. For methanol made from
biomass or air-captured CO2 it is in effect a removal that exists only in
China's account. It is shown because China's target is territorial, labelled as
trade, with that explanation. A memo of the model's full carbon imports and
exports in fuels is produced with the results, from the model's own trade
flows.

## 9. Mapping to EFC's five factors

| EFC factor | Bars |
|---|---|
| Energy efficiency improvement | two visible parts. *Less demand*: the demand bars and process CO2, each without its trade part. *Efficiency*: the efficiency bars |
| Renewable power decarbonisation | power decarbonisation, by category |
| Electrification | switches labelled electrification |
| Non-electric fuel shift | switches labelled fuel shift, by carrier; cleaner hydrogen, ammonia and methanol; and, as visible parts "district heat" (cleaner district heat) and "fuel supply" (cleaner oil products and the fuel-supply bar), each without its trade part. Cleaner methanol is shown in two parts: "methanol" for what China uses, and "methanol for export" for the methanol that leaves through an export service that exists in the baseline |
| CCS/CDR | three visible parts. *Captured*: process CO2 captured at kilns; capture at industrial users. *Removed by technology*: stored biogenic and air-captured CO2, with all bars of the direct air capture service. *Land use*: land-use carbon |

Shown beside the five factors and not inside them:

- **Trade**: the demand bars of export services; switches to imported
  materials; the import-share terms of section 5 and the import-content term
  of produced carriers; the trade part of process heat and process CO2
  (section 8); carbon in exported fuels.
- **Products**: carbon stored in plastics.
- **Unused output**, and the **gap**.

Every bar and line has exactly one place. The five factors plus these lines
equal the difference in total CO2, land use included.

**What "other" in the fuel shift holds.** It is every switch to a fuel that is
neither electricity nor hydrogen, ammonia or methanol: biomass, gas, district
heat, solar heat and ethanol as a fuel, and ethanol as a feedstock for
plastics. A switch is valued at what the service emitted per unit on the fuel
it left, less what it emits on the fuel it moved to, so coal to gas counts
here as well as coal to biomass. Biomass carries no CO2, as in the model's own
accounts (section 2). The file `results/switch_pairs.csv` lists each switch.
In the scenarios of 2026-12-14 (baseline version 15, net zero version 4) the
part is 485 Mt CO2 in 2060:

| Switch | Mt CO2 in 2060 |
|---|---|
| Industrial heat, coal to biomass | 219 |
| Industrial heat, gas and oil products to biomass | 73 |
| Cement, aluminium and chemicals furnaces, to biomass | 55 |
| Plastics, gas cracker to ethanol-based ethylene | 87 |
| Cement furnaces, coal to gas | 45 |
| Others, each below 5 | 6 |

Fossil capture in power plants and in hydrogen, ammonia and methanol production
stays in the bar of its carrier, as in the Maryland figures, and is also
reported in a memo of all fossil and process CO2 captured.

## 10. Worked example

One heating service, invented numbers. Intensities in kt CO2 per unit of
carrier. Gas has a carbon content of 60 in both scenarios.

| | Demand | Share: electric / gas / hydrogen | Input per unit of heat: electric / gas / hydrogen | Intensity: electricity / hydrogen |
|---|---|---|---|---|
| Baseline | 100 | 0.2 / 0.8 / 0 | 1.0 / 1.1 / – | 150 / – |
| Policy | 90 | 0.6 / 0.3 / 0.1 | 0.5 / 1.0 / 1.2 | 10 / 15 |

Electric heat is resistance heating in the baseline and mostly heat pumps in
the policy scenario. Emissions are 8,280 and 2,052.

| Bar | Calculation | Result |
|---|---|---|
| Demand | (100 − 90) × (0.2×1.0×150 + 0.8×1.1×60) | 828 |
| Efficiency | 90 × (0.2×(1.0−0.5)×150 + 0.8×(1.1−1.0)×60) | 1,782 |
| Power decarbonisation | 90 × 0.2 × 0.5 × (150 − 10) | 1,260 |
| Cleaner hydrogen | baseline share of hydrogen is 0 | 0 |
| Electrification (gas to electric) | 90 × 0.4 × (1.0×60 − 0.5×10) | 1,980 |
| Fuel shift, hydrogen (gas to hydrogen) | 90 × 0.1 × (1.0×60 − 1.2×15) | 378 |
| Total | | 6,228 |

Gas is the only group that loses share, so both switches displace gas.
Hydrogen is absent from the baseline, so its whole credit is in the switch.

## 11. Figures

- **Wedges over time**: the bars for every model year from 2030 to 2060,
  stacked between the baseline and the policy emission paths.
- **Waterfall for 2060**: the baseline total in 2060, one step per factor
  with its parts stacked inside, the lines beside the factors, and the policy
  total in 2060.
- **Cumulative totals** from 2030: the bars of each period times its length,
  as horizontal bars.
- **Waterfall from 2030 to 2060**, in the layout of the Maryland brief:
  emissions in 2030, the change the baseline makes by itself up to 2060, the
  five factors in 2060 with their parts named beside the bars, the lines
  beside them, and the policy total in 2060.
- **Hydrogen, ammonia and methanol** by use and production route.

Every bar is given in Mt CO2 and as a share of the total reduction.

## 12. Differences from the sources

| | Schreyer 2020, Horowitz 2022 | Here |
|---|---|---|
| Comparison | baseline against policy, same year | same |
| Order | efficiency, power, electrification and hydrogen, other fuels | same; switches valued against the displaced groups |
| Level | final energy | service delivered |
| Efficiency of electrification | fixed factors, transport only | from the model's coefficients, all sectors |
| Materials | none | steel routes, process heat by carrier, imports |
| Hydrogen | Horowitz: switch term only; does not sum to the total | cleaner-production and switch terms; sums exactly |
| Ammonia, methanol | not separate | separate carriers |
| Power split | Horowitz: renewables and capture, by change in generation | four categories plus losses and storage, per unit delivered |
| Capture | inside the bars | process and industrial capture in the fifth factor; the rest inside the bars with a memo |
| Trade, carbon in products | not shown | own lines; imports replacing domestic production are labelled trade |

The 2020 policy brief on China that EFC cites gives no method. That its
waterfall was computed like Horowitz et al. is an inference.

## 13. Limits and open points

- The split depends on the order, most of all between power decarbonisation and
  electrification.
- The result is relative to the baseline.
- `chn_nz2060_sf` carries emission caps for all twelve regions from a global
  1.5°C scenario, and China's cap is negative from 2060. The comparison shows
  China under that global policy.
- The pairing of gaining and losing groups is proportional by assumption.
- Grouping technologies into carrier groups and routes is a mapping made by
  hand. A technology placed in the wrong group moves tonnes between bars while
  the total still adds up.
- No published study splits a carrier's abatement between cleaner production of
  existing demand and new uses. Section 6 is our construction.
- Whether fossil capture in power and fuel production should also move to the
  fifth factor is open. Its share of stored fossil and process CO2 in the
  policy scenario falls from about 65% in 2030 to about 3% in 2060.
- The policy scenario imports steel, aluminium, plastics and methanol in place
  of domestic production. That is carbon leakage. It is labelled trade wherever
  the method can see it: the material itself, its process heat and process CO2,
  the import share of fuels, and falling exports. Electricity and other inputs
  to a route that shrinks go through the switch to imports, which is valued at
  policy intensities. Where the policy grid is clean this is almost nothing:
  the electricity of aluminium that moves abroad is then credited to power
  decarbonisation, not to trade. The README gives the size.
- How the 2020 brief was computed could be asked of its authors.

What the model offers, read from dumps of both scenarios for `R12_CHN` taken on
2026-11-25:

- The relation `CO2_Emission` books carbon where it enters or leaves the
  region, in Mt C: extraction, imports, exports, storage, clinker, aluminium
  anodes, limestone in steel, and carbon embedded in plastics and carbon black.
  With the land-use terms it equals China's cap in every year.
- The relations `CO2_cc`, `CO2_ind`, `CO2_r_c`, `CO2_trp` and `CO2_feedstocks`
  are a second bookkeeping used for reporting. They do not give emissions by
  user and are a cross-check only.
- A reconstruction of CO2 from fuel inputs and carbon contents matched the
  model's total to under 0.1 Mt C in the years tried, once methanol sold to
  chemicals demand and the 0.99 storage factor were included.
- Exported and imported methanol carry 0.549 Mt C per GWa.
- Clinker emits 0.15 Mt C per Mt as process CO2; the capture add-on sends 0.135
  to storage.
- Land use is a single net coefficient per land technology.
- Gas pyrolysis makes 37% of policy hydrogen in 2060 and stores 58 Mt C as
  carbon black.

## 14. Contract for the calculator

The calculator reads tables and writes tables. It imports nothing from the
model. CO2 is in Mt CO2 per year, energy in EJ per year, each service in its
own unit. Years are 2030 to 2060.

**Input tables** (long format; `scenario` and `year` in every table). Amounts
are totals for the year, not per unit.

| Table | Columns | Content |
|---|---|---|
| `end_use` | sector, service, kind, factor, serves, group, label, service_delivered | one row per group. `kind` is `domestic` or `export`. `factor`, if filled, is `removed by technology`. `serves` names the material service that a process-heat service or an export service belongs to. `kind`, `factor` and `serves` are constant within a service. `label` is one of: `electrification`, `fuel shift: hydrogen`, `fuel shift: ammonia`, `fuel shift: methanol`, `fuel shift: other`, `trade` (the imports group of a material), `none` (a group that can only lose share) |
| `group_inputs` | service, group, carrier, amount | carrier taken by the group |
| `group_capture` | service, group, captured_co2 | fossil CO2 captured at the user and stored |
| `carriers` | carrier, kind, label, delivered, direct_co2, imports, import_content, captured_co2, solid_carbon | `kind` is `produced` or `direct`. `label` of a produced carrier is `power`, `hydrogen`, `ammonia`, `methanol` or `other` (oil products, heat and any other produced carrier; reported under fuel supply). `delivered` is all that users take, imports included, and equals the sum of `group_inputs` and `carrier_inputs` for that carrier. `direct_co2` is the CO2 of domestic supply that does not come from a carrier input, minus fossil CO2 and solid carbon stored; for a direct fuel it is domestic supply × carbon content plus upstream emissions. It may be negative. `import_content` is CO2 per unit imported. `captured_co2` and `solid_carbon` repeat what was stored, for the memo only |
| `carrier_inputs` | carrier, input_carrier, amount | carriers, direct fuels included, taken to make a produced carrier. A direct fuel has none |
| `power_mix` | source, category, generation, co2, captured_co2 | `category` is `renewables`, `nuclear`, `fossil with capture` or `unabated fossil`. `co2` as `direct_co2`, per source; the sources sum to the `direct_co2` of electricity. `captured_co2` for the memo only |
| `power_inputs` | source, input_carrier, amount | carriers taken by each source; they sum to the `carrier_inputs` of electricity, leaving out electricity taken by electricity itself (storage, own use) |
| `process` | process, serves, gross_co2, captured_co2 | `serves` optional; both amounts are positive, and the row contributes `gross_co2 − captured_co2` |
| `lines` | line, co2 | one of `stored biogenic`, `stored air-captured`, `land use`, `exported fuels`, `products`, `unused output`, with the signs of section 8 |
| `totals` | co2 | total CO2, land use included; may be negative |

The electricity carrier is the one whose `label` is `power`.

**Output tables:**

| Table | Columns |
|---|---|
| `bars` | year, service, bar (demand, efficiency, cleaner carriers, switch, fuel supply, capture), value |
| `switch_pairs` | year, service, losing group, gaining group, label, value |
| `carrier_split` | year, bar (cleaner carriers or fuel supply), originating carrier, cause (own production, content of imports, import share), label, value |
| `power_split` | year, category, part (within, mix), value; the losses term has category and part `losses and storage` |
| `trade_parts` | year, service or process, bar, trade part, rest |
| `lines` | year, line, value: the bar of each line (baseline minus policy), with process CO2, process CO2 captured and the gap |
| `memo` | year, scenario, item, value: electricity taken to make each produced carrier (EJ) and its share of generation; fossil and process CO2 captured at users, at carrier plants and at kilns; solid carbon stored |
| `factors` | year, factor, part, value. Factors and parts are those of section 9: `efficiency` (less demand, efficiency), `power` (the four categories, losses and storage), `electrification`, `fuel shift` (hydrogen, ammonia, methanol, methanol for export, other, fuel supply), `ccs/cdr` (captured, removed by technology, land use), `trade`, `products`, `unused output`, `gap` |

**Checks on input.** Each raises `ValueError` naming scenario, year and row:
a missing value in a required column; duplicate keys; a year in only one
scenario; a scenario-year with all amounts zero; a value outside the lists
given above for `kind`, `factor`, `label`, `category` and `line`; not exactly
one carrier labelled `power`; a negative value in `service_delivered`,
`amount`, `delivered`, `imports`, `generation`, `gross_co2`, `captured_co2` or
`solid_carbon`; imports larger than delivered; an imports group with inputs; a
scenario with no rows, or the same scenario named twice; a `serves` that does
not name a domestic service without `serves` and `factor`, or that differs
between scenarios; a group with inputs or capture and zero service delivered,
or absent from `end_use`; a carrier used but absent
from `carriers`; a direct fuel with carrier inputs; `delivered` differing from
the sum of its uses, or `power_mix` and `power_inputs` from the electricity
rows, by more than 1e-6 of the larger value or 1e-9 in absolute terms; a
negative intensity of any carrier. A group labelled `none` that gains more than
1e-9 in share is refused; a smaller gain is rounding, and its pair is reported
under efficiency.

**Tests.** The repository has no pytest: a test file is a standalone program
that prints PASS or FAIL per case and exits nonzero on any failure. Intensities
below are per unit; where a case gives intensities directly, the tables are
built to give them.

1. **Worked example** of section 10: 828, 1,782, 1,260, 0, 1,980, 378, total
   6,228.
2. **Order.** One service, 100 → 80, an electric group (share 0.3 → 0.6, grid
   150 → 10) and a group on a direct fuel (70 → 40), input 1 for both: demand
   1,880, power decarbonisation 3,360, electrification 1,440, fuel supply 960,
   and not 440, 8,400, −3,300, 2,100.
3. **Closure.** On 200 seeded random pairs of states (at least three services,
   groups with several carriers, capture at users, carriers feeding each other
   in a cycle, imports, a group absent in one scenario), the bars sum to the
   difference within 1e-9 relative.
4. **The identity reproduces the tables.** For each scenario, the emissions
   from the identity equal the sum over carriers of
   `direct_co2 + imports × import_content`, minus the sum of `group_capture`,
   within 1e-9. A case with losses, an imported share, a power plant with
   capture and a carrier made from another must pass.
5. **Splits sum.** For services without a `factor`: switch pairs to the switch
   bar; `carrier_split` to the cleaner-carriers and fuel-supply bars;
   `power_split` to the own-production part of the electricity row; all within
   1e-9.
6. **A carrier changes route.** One service of 100 in both scenarios, half on
   hydrogen and half on electricity, input 1. Coal has content 100. Baseline:
   hydrogen takes 2 coal, electricity 1.5 coal. Policy: hydrogen takes 1.5
   electricity, electricity 0.1 coal. Cleaner carriers 16,250, of which
   cleaner hydrogen 9,250 and power decarbonisation 7,000.
7. **New route with capture.** Steel 100 in both. Baseline: blast furnace
   only, 2 coal (content 100). Policy: half on a new route taking 1.5 gas
   (content 60) and capturing 80 per unit. Switch 5,500, capture 4,000.
8. **Import share.** The three methanol cases of section 5: 150 trade and 0
   cleaner methanol; 75 trade and 25 cleaner methanol; 148.5 trade and 2.5
   cleaner methanol. And a direct fuel: heat 100 on gas, input
   1, domestic gas 60 per unit, imported gas 55, import share 0.8 → 0.2: fuel
   supply bar −300, all of it trade.
9. **Power split.** Electricity use 100 in both. Baseline: 10 imported at zero
   content; generation coal 80, wind 20; coal takes 2.5 coal (content 100) per
   unit generated. Policy: no imports; generation coal 10, coal with capture
   10, wind 80, nuclear 20; coal takes 2.4, coal with capture takes 3.0 and
   stores 270 per unit generated. Cleaner carriers 17,300: import share
   −2,222.2 (trade); own production 19,522.2 = renewables 14,000, nuclear
   5,000, fossil with capture 2,200, unabated fossil within-source 100, losses
   and storage −1,777.8. A second case adds storage that takes 5 electricity
   per 100 delivered in the policy scenario only, and checks that the split
   still sums with the extra term under losses and storage.
10. **Zero-baseline service.** Heat 100 on electricity in both, grid 150 → 10;
    a second service of 3 in the policy only, taking 1 electricity per unit,
    with `factor` set. Its demand bar is −450 and its cleaner-carriers bar
    +420, both reported under the factor; power decarbonisation is 14,000, not
    14,420. The same case without `factor` gives 14,420. Separately: a service
    of 10 in the policy only, taking 1 gas (content 60) per unit and capturing
    30 per unit, gives demand −600 and capture +300. And a new export: the same
    heat service, plus an export service of 50 in the policy only taking 1
    electricity per unit; trade −500, power decarbonisation 14,000.
11. **Production moved abroad.** Aluminium: demand 100 → 90, import share
    0.1 → 0.4, exports 20 → 5. Its heat service: 220 → 106.2, emission per unit
    of heat 50 in the baseline and 20 in the policy scenario. Demand bar of the
    heat service 5,690, of which trade 4,200 and efficiency 1,490. The demand
    bar of the export service is trade; with the exported aluminium made at 300
    per unit in the baseline it is 4,500.
12. **Factors.** The worked example plus: gross process CO2 500 → 450 with
    captured 0 → 300; lines (baseline, policy): stored biogenic 0, −120; stored
    air-captured 0, −40; land use −200, −260; exported fuels −10, −60; products
    −30, −35; unused output 20, 25; totals 8,560 and 1,705. Result: efficiency
    2,660 (less demand 878, efficiency 1,782); power 1,260; electrification
    1,980; fuel shift 378; captured 300; removed by technology 160; land use
    60; trade 50; products 5; unused output −5; gap 7; sum 6,855.
13. **A group that disappears.** Heat 100 in both. Baseline: half on coal
    boilers taking 1.1 coal (content 100), half on electricity taking 0.4.
    Policy: all on electricity taking 0.4. Grid 10 in both. Electrification
    5,300, efficiency 0.
14. **Pairing.** One service of 100 in both, input 1 for every group, the same
    intensities in both scenarios: coal 100, gas 60, electricity 10, hydrogen
    20. Shares coal 0.5 → 0.1, gas 0.3 → 0.2, electricity 0.2 → 0.5, hydrogen
    0 → 0.2. Pairs: coal to electricity 2,160; gas to electricity 300; coal to
    hydrogen 1,280; gas to hydrogen 160; total 3,900. And production coming
    back: steel 100 in both, imports 0.5 → 0, electric arc furnace 0.5 → 1
    taking 2 electricity at 10 in both; the pair is −1,000, labelled trade.
15. **Content of imports.** Heat 100 on gas, input 1, half imported in both,
    domestic gas 60, imported gas 55 → 50: fuel supply 250, labelled fuel
    supply. Methanol use 100, half imported in both, domestic methanol 2.5 in
    both, imported 1.0 → 0.8: cleaner carriers 10, labelled trade. Coal use
    100, import share 0.3 → 0, domestic coal 100, imported 95 with no content
    given for the policy scenario: fuel supply −150, all of it trade. The
    mirror case, import share 0 → 0.3 with no content given for the baseline:
    fuel supply 150, all of it trade.
16. **Edge cases** return finite values and follow section 7: identical
    scenarios give all bars and splits zero; a group absent in the baseline; a
    service with zero policy demand (its whole difference in the demand bar); a
    service with zero demand in both; a carrier delivered in only one scenario;
    a carrier entirely imported in one scenario; a power source absent in one
    scenario; electricity with no generation in one scenario; a served material
    with no baseline production; no group losing share.
17. **Every factor part.** One hand-computed case, with its derivation in the
    test file, in which every part of every factor of section 9 is nonzero and
    asserted separately: a heat service with several groups and `serves`, a
    process row with `serves`, capture at a user, a capture retrofit in power,
    a produced carrier labelled `other`, each fuel-shift label, an imports
    group, an export, and every line.
18. **Bad input.** Each check on input is triggered and raises `ValueError`
    with scenario, year and row in the message. A negative `totals` and a
    negative `direct_co2` are accepted.

## 15. Building the input tables

The tables are built from regional dumps by exploration, not from a recipe
fixed in advance. Two reviews showed that the model's detail decides the
grouping, and that it is found by trying.

- Every technology with activity in either scenario is mapped to a service and
  group, to a carrier route, to a line, or to a list of exclusions with a
  reason. An unmapped active technology stops the run.
- A flow is the activity of a vintage times the coefficient of that vintage.
- A transport service is measured in passenger-km or tonne-km: the vehicles'
  output times what the usage technologies make from one unit of it in that
  scenario and year. That coefficient differs between years.
- Transport losses of a direct fuel fall on domestic and imported supply
  alike: imports are counted as what arrives, with the same carbon.
- Unused output of a produced carrier is taken from domestic production;
  imports of that carrier stay whole. A direct fuel is one pool, so less use
  of it removes domestic and imported supply in proportion.
- Test 4 of section 14 is run on the real tables, and the tables' total is
  compared per year with the model's `CO2_Emission` plus land use.
- Each grouping decision that moves more than 50 Mt CO2 in any year is
  written down with its numbers before it is fixed (see the README).

Traps: Mt C to Mt CO2 is 44/12; GWa to EJ is 0.031536; ammonia is in Mt,
methanol in GWa or Mt depending on the level; modes distinguish methanol as
fuel from methanol as feedstock; coal and gas for steel appear a second time at
level `dummy_emission`; coal is a pool of coal and lignite; the year 2110 is
never used.

## 16. Comparing two years

`run_over_time.py` uses the same calculator to compare two years instead of
two scenarios: a start year (for example the baseline in 2025) takes the place
of the baseline, and the policy scenario in its end year (2060) the place of
the policy. Nothing else changes. The factors then add up to the whole change
between the two totals, as in the figure of the Maryland brief, where the five
strategies explain all of the drop from the peak to 2060.

Two things read differently from the scenario comparison:

- The demand bar is the growth or fall of each service between the two years,
  valued at the start year's technology. It is drawn first and goes up when
  demand grows. It is a net number: growing and shrinking services offset.
- Many technologies of the end year do not exist in the start year, so more of
  the result passes through the rules for absent groups and for services with
  no baseline (section 7).

The scenario comparison answers what the net-zero target adds beyond the
baseline. The comparison of two years answers how China gets from the start
year to net zero, and credits to the five factors also what the baseline
already does.

## Sources

- Schreyer et al. 2020, Environ. Res. Lett. 15:114016,
  doi:10.1088/1748-9326/abb852, supplement S17.
- Horowitz et al. 2022, Joule 6:1357, doi:10.1016/j.joule.2022.06.004,
  supplement S1.3.
- Yu et al. 2020, "Five Strategies to Achieve China's 2060 Carbon Neutrality
  Goal", University of Maryland Center for Global Sustainability.
- Ang & Goh 2019, Energy Economics 83:74, doi:10.1016/j.eneco.2019.06.013.
- Ang, Liu & Chew 2003, Energy Policy 31:1561,
  doi:10.1016/S0301-4215(02)00206-9.
- Albrecht, François & Schoors 2002, Energy Policy 30:727,
  doi:10.1016/S0301-4215(01)00131-8.
- IPCC AR6 WGIII (2022), Cross-Chapter Box 8.
- IPCC 2006 Guidelines for National Greenhouse Gas Inventories, vol. 2 ch. 2,
  vol. 3 ch. 1 and ch. 3.
