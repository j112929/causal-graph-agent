# ADR 0004: reference baselines and honest offline comparisons

Accepted for M4. Implement seven explicit control flows with the same initial
fixtures, candidate interventions, budgets and deterministic mock reasoner:

| Policy | Execution | Recovery |
|---|---|---|
| ReAct reference | sequential observation/action loop | try repairs on live fixture |
| Plan-and-Execute reference | static sequential plan | one heuristic repair and full rerun |
| GraphPlan reference | concurrent DAG | retry failed subgraph without changing configuration |
| Graph + verbal reflection | concurrent DAG | one unverified heuristic explanation/repair |
| Graph + causal reflection | concurrent DAG | isolated intervention trials and full rerun |
| Graph + causal replanning | concurrent DAG | isolated trials and affected-subgraph execution |
| Full local agent | concurrent DAG | causal replanning with frozen verified development skills |

These are runnable research references, not reproductions of published LLM agent
implementations. ReAct may solve this small finite action space cheaply by trying
repairs directly. Causal experiments may cost more. Report those outcomes without
claiming universal superiority. Heuristic policies are intentionally simple and
fallible; candidate repair values are known fixture actions, not synthesized code.

Environment A generates variable-size DAGs with known roots and independent
branches. B simulates worker loss and configuration faults in local asynchronous
workflows; it is not a distributed cluster. C runs generated Python dependency,
configuration, compilation and assertion fixtures in isolated temporary folders.
D models workload, batch, cache and scheduler effects with an explicit simulated
capacity/latency function, not hardware inference measurements.

Development and held-out partitions have disjoint environment/seed identities,
not merely different labels. Learn verified skills only on development cases,
freeze them before evaluation and record their provenance/digest. Online trials
may solve a held-out task, but may not update cross-task memory/policy. Related
profiles permit measured memory reuse; they do not establish transfer to novel
causal mechanisms. Drift control deliberately changes that relationship.

Measure actual task calls, sandbox calls, cost units, elapsed wall time, mock
reasoner output tokens, recovery/replanning work and single-root accuracy. Record
offline memory-learning cost separately from evaluation episode cost. Count paid
LLM tokens as zero, not estimated language-model savings. Bootstrap seeds as
clusters for call-count intervals; show Wilson success intervals and paired
ablations. Non-memory ablations are nested feature removals, not orthogonal causal
factorial estimates. Timestamps/UUID digests and wall-clock timings vary even when
seeded outcomes/counts reproduce. No fabricated production or model benchmarks.
