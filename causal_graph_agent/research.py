"""Reproducible confounding and uncertainty benchmarks with known ground truth."""
import argparse
import json
import math
import statistics
from pathlib import Path
from .scm import FiniteSCM, World, Mechanism


def confounded_model(treatment_gain=10, confounded=True):
    # Severity U both selects treatment and causes outcome; R supplies response
    # variation and A assigns observational treatment. U is hidden in the report.
    if not 0 <= treatment_gain <= 20:
        raise ValueError('treatment gain must keep outcome probabilities in [0,1]')
    worlds = [World({'U':u,'A':a,'R':r}, .5*.1*.01)
              for u in (0,1) for a in range(10) for r in range(100)]
    mechanisms = {
        'treatment': Mechanism(('U','A'), lambda s:int(s['A'] < ((9 if s['U'] else 1) if confounded else 5))),
        'recovered': Mechanism(('U','R','treatment'),
            lambda s:int(s['R'] < ((30 if s['U'] else 80) + treatment_gain*s['treatment'])))}
    return FiniteSCM(worlds,mechanisms,assumptions=(
        'Known synthetic mechanisms and joint P(U); severity is an unobserved common cause.',
        'No causal identification from observational data alone; interventions replace treatment equation.'))


def wilson(successes, n, z=1.96):
    if n <= 0 or not 0 <= successes <= n:
        raise ValueError('invalid binomial counts')
    p=successes/n
    center=(p+z*z/(2*n))/(1+z*z/n)
    half=z*math.sqrt(p*(1-p)/n+z*z/(4*n*n))/(1+z*z/n)
    return max(0,center-half),min(1,center+half)


def calibration(probabilities, outcomes, bins=10):
    if len(probabilities) != len(outcomes) or not probabilities or bins < 1:
        raise ValueError('nonempty paired samples required')
    if any(not math.isfinite(p) or not 0 <= p <= 1 for p in probabilities) or any(y not in (0,1) for y in outcomes):
        raise ValueError('binary outcomes and finite probabilities required')
    groups=[[] for _ in range(bins)]
    for p,y in zip(probabilities,outcomes):
        groups[min(int(p*bins),bins-1)].append((p,y))
    rows=[]
    for group in groups:
        if group:
            predicted=statistics.mean(p for p,_ in group)
            observed=statistics.mean(y for _,y in group)
            rows.append({'n':len(group),'predicted':predicted,'observed':observed,
                         'observed_95pct_wilson':wilson(sum(y for _,y in group),len(group))})
    return {'n':len(outcomes),'brier_score':statistics.mean((p-y)**2 for p,y in zip(probabilities,outcomes)),
            'expected_calibration_error':sum(r['n']*abs(r['predicted']-r['observed']) for r in rows)/len(outcomes),
            'bins':rows}


def benchmark(seeds=range(20), samples_per_seed=500):
    seeds=list(seeds)
    if len(seeds)<2 or samples_per_seed<1:
        raise ValueError('at least two seeds and positive sample size required')
    model=confounded_model()
    observed=[model.observe({'treatment':t},'recovered').mean for t in (0,1)]
    causal=[model.intervene('treatment',t,'recovered').mean for t in (0,1)]
    # Independent randomized intervention outcomes evaluate fixed known-model
    # predictions. No estimation or improvement uses these held-out draws.
    trials=[]
    predictions,outcomes=[],[]
    interval_coverage=[]
    for seed in seeds:
        arm=[model.sample(samples_per_seed,seed*2+t,{'treatment':t}) for t in (0,1)]
        means=[statistics.mean(row['recovered'] for row in rows) for rows in arm]
        trials.append({'seed':seed,'empirical_effect':means[1]-means[0]})
        for t,rows in enumerate(arm):
            lo,hi=wilson(sum(row['recovered'] for row in rows),len(rows))
            interval_coverage.append(lo <= causal[t] <= hi)
            predictions.extend([causal[t]]*len(rows))
            outcomes.extend(row['recovered'] for row in rows)
    values=[r['empirical_effect'] for r in trials]
    half=1.96*statistics.stdev(values)/len(values)**.5
    mean=statistics.mean(values)
    ablations=[]
    for name,gain,is_confounded in [('confounded_positive',10,True),
            ('confounded_null',0,True),('randomized_positive',10,False)]:
        case=confounded_model(gain,is_confounded)
        association=case.observe({'treatment':1},'recovered').mean-case.observe({'treatment':0},'recovered').mean
        truth=case.intervene('treatment',1,'recovered').mean-case.intervene('treatment',0,'recovered').mean
        ablations.append({'case':name,'observational_association':association,
            'interventional_effect':truth,'analytic_ground_truth':gain/100,
            'naive_observational_absolute_error':abs(association-gain/100),
            'scm_absolute_error':abs(truth-gain/100)})
    return {'model_version':model.model_version,'assumptions':model.assumptions,
        'seeds':seeds,'samples_per_arm_per_seed':samples_per_seed,'confounding_ablations':ablations,
        'observational_association':observed[1]-observed[0],
        'ground_truth_interventional_effect':causal[1]-causal[0],
        'empirical_effect_mean':mean,'approx_95pct_mean_interval':[mean-half,mean+half],
        'effect_rmse':math.sqrt(statistics.mean((x-(causal[1]-causal[0]))**2 for x in values)),
        'calibration':calibration(predictions,outcomes),
        'binomial_interval_coverage':{'nominal':.95,'observed':statistics.mean(interval_coverage),
            'trials':len(interval_coverage),'coverage_95pct_wilson':wilson(sum(interval_coverage),len(interval_coverage))},
        'runs':trials,
        'limitations':'Exact finite known SCM. Sampling intervals measure Monte Carlo variation, not uncertainty about mechanisms or observational identification. Calibration is measured, not guaranteed for transferred models.'}


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument('--output',default='results/causal-research.json')
    args=parser.parse_args()
    report=benchmark()
    target=Path(args.output)
    target.parent.mkdir(parents=True,exist_ok=True)
    target.write_text(json.dumps(report,indent=2))
    print(json.dumps({k:report[k] for k in ('observational_association','ground_truth_interventional_effect','empirical_effect_mean','approx_95pct_mean_interval','effect_rmse')},indent=2))

if __name__=='__main__': main()
