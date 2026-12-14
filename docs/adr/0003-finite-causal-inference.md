# ADR 0003: finite exact causal inference and measured calibration

Accepted for M3. Keep the M1 point-context SCM API compatible. Add `FiniteSCM`
for a normalized finite joint distribution over exogenous worlds, including
correlated variables and hidden common causes. Structural mechanisms declare
parents; DAG validation determines order. Mechanisms receive only their parents.
A do-operation replaces an endogenous equation; it cannot edit an exogenous
variable. Parent edges remain assumptions unless explicitly annotated with
externally supplied experimental evidence and provenance. Annotation never fits
or rewrites the equations.

Abduction filters worlds against factual evidence and renormalizes their prior
weights. Counterfactual prediction evaluates the changed mechanisms in those same
posterior worlds. Ambiguous evidence returns a distribution, rather than choosing
a convenient explanation. Impossible evidence and unknown variables cause
abstention. Effects integrate paired potential outcomes over the same U. Results
label observational conditionals, model intervention estimates and counterfactual
estimates separately, carrying assumptions and evidence likelihood. No model
estimate is automatically promoted into experimental memory.

Means, variances, quantiles and entropy describe outcome uncertainty conditional
on the supplied model. They do not capture uncertainty about its correctness.
Support is explicitly finite and capped; no automated latent-confounder discovery,
continuous integration or identification from observational data is claimed.

The research suite uses known severity confounding, a null-effect control and a
randomized-assignment control. It compares observational association with exact
ground-truth interventions. Independent seeded randomized draws measure effect
RMSE, Brier score, calibration error, binwise Wilson intervals, and empirical
95% interval coverage. Calibration is evaluated on draws not used to fit the
model. Coverage is reported with its own uncertainty; finite-sample calibration
is not presented as a universal guarantee or evidence of transferability.
