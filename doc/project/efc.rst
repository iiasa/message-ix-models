Energy Foundation China
***********************

MESSAGE team has been working with Energy Foundation (China) on the model inter-comparison activities (China Model Intercomparison (CMIN) online database, 
8 models in all including global and national models) since 2022. 

- GCAM, University of Maryland
- MESSAGEix, IIASA
- REMIND, PIK
- DREAM, LBNL
- EPS, Energy Innovation
- PECE_LIU, Harbin Institute of Technology
- TIMES China, Tsinghua University
- IPAC-AIM/technology, Zhejiang University of Technology
- CNCAP, Tsinghua University

The CMIN database can be accessed at https://data.ene.iiasa.ac.at/cmin-explorer/#/login.
The research uses :doc:`/buildings/index`.

EFC 2022
========
- Project lead: :gh-user:`volker-krey`
- Lead modeler: :gh-user:`guofei2016`

EFC 2023
========
- Project lead: :gh-user:`volker-krey`
- Lead modeler: :gh-user:`guofei2016`

EFC 2024
========
- Project lead: :gh-user:`guofei2016`, :gh-user:`volker-krey`
- Lead modeler: :gh-user:`yiyi1991`, :gh-user:`guofei2016`, :gh-user:`junukitashepard`

Scenario matrix
---------------
``Cpol_netzero``
   Current policy efforts through 2030 and extended to 2035,
   emissions (CO2 FFI) peak year by 2030 at least,
   net-zero CO2 FFI by 2060 in R12_CHN.

``Aclt_netzero``
   Accelerated policy actions through 2035,
   key policies are extended or further accelerated in 2030 and to 2035,
   emissions (CO2 FFI) peak year no later and lower than Cpol_netzero,
   net-zero CO2 FFI by 2060 in R12_CHN.

Starting scenarios
------------------
SSP2 v0.18

Working paper
-------------
China’s carbon neutrality pathways with consideration of energy security, a deep dive working paper led by Jun, Yiyi, and Volker. Currently revising for submission as an academic journal article.
Link (to be added)

EFC 2025
========
- Project lead: :gh-user:`yiyi1991`, :gh-user:`volker-krey`
- Lead modeler: :gh-user:`yiyi1991`, :gh-user:`Tyler-lc`

Working paper
-------------

Green Synthetic Fuels for Industrial and Transport Applications in China: Policy Assessment and Long-Term Decarbonization Pathways toward 2060, 
a journal paper and a deep dive working paper led by Luca, Yiyi, and Sid.

The working paper will cover: 

i) the production of hydrogen, methanol, and ammonia by a range of technologies with different energy inputs; 

ii) the demand projection of downstream sectors considering the current and near-term policies (industries, vehicles, power, etc.); 

iii) the distribution of these fuels at aggregated level and China’s role in the global supply chain. 

The results will show the role of green synthetic fuels in China’s decarbonization pathways (e.g., uptake of green synthetic fuels in energy demand sectors, 
comparison with other mitigation options, investment required, infrastructure required, demand scaling-up levers, policy gaps, etc.), as well as the role of 
China in the global supply chain of green synthetic fuels (e.g., the role of China in a more general context with an increasing demand for low-carbon transition globally).  

Branch
------
Development branch for EFC 2025 work (to be added)


Levelised cost of production
============================

:mod:`.project.efc.levelised_cost` computes,
for a solved scenario,
the single-period levelised cost of each technology producing one commodity,
for example ammonia or hydrogen,
and plots it:
a bar for the gross cost,
a diamond for the cost net of by-product credits.
The scenario is read without being checked out.

.. code-block:: shell

   mix-models --url "ixmp://PLATFORM/MODEL/SCENARIO#VERSION" efc levelised-cost \
     --commodity NH3 --level secondary_material --year 2030 --unit "USD2005/t NH3"

.. automodule:: message_ix_models.project.efc.levelised_cost
   :members:


EFC resource-origin estimates
=============================

The full EFC report appends ``Estimate|Origin|<carrier>|<kind>|<use>|<producer>``
rows for hydrogen, methanol and ammonia. These are proportional accounting
estimates, not traced molecules, bilateral supplier provenance, or certificates.
Existing legacy and Genno rows are unchanged by the allocation calculation.
Partial-domain reporting does not opt into origin accounting.

Canonical regional production shares allocate gross exports and the existing
regional bunker assignment. Global production shares, excluding duplicate World
rows, allocate imports. Route net trade is signed exports minus imports minus
bunkers. Domestic consuming-technology shares normalize production minus allocated
exports plus allocated imports on the audited carrier basis; bunkers are not
subtracted again. Methanol fuel/feedstock production is intentionally pooled.
Positive use with an unusable or negative route pool fails rather than selecting
a fallback origin. Unsupported whole leaf-years contribute structural zeros only
to arithmetic; observed consumer coordinates are retained.

Captive refinery hydrogen (``catalytic_reforming_ref`` to ``hydro_cracking_ref``)
is separate from merchant hydrogen. Coefficient guards validate carrier bridges
against inspected model input/output coordinates. Reported bunker inputs already
include their loss coefficients; those losses are not applied twice.

``Estimate|Origin|Non-Additive|Methanol|HVC via MTO|<producer>`` is a separate
downstream view. It weights ethylene/propylene consumed by ``production_HVC`` by
each olefin pool's MTO production fraction, then attributes only that portion to
methanol origins. BTX has no MTO contribution. Do not add this view to direct
``MTO_petro`` methanol use or infer plastics/textiles applications from it.

Verification uses separate checked copies of one immutable solved seed. It
compares every pre-existing persisted coordinate/value and workbook value
exactly, validates new route totals, and re-reports only the new clone in another
process to check repeatability. Numerical roundoff bounds apply only to new
arithmetic identities, including gross operands for near-cancelling net trade.
Customer methodological review remains required before release.
