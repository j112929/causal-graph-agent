"""Fixed evaluation definitions; proposing policies cannot redefine these."""
import hashlib
from pathlib import Path
from .environments import Case, ENVIRONMENTS, manifest


def suite_fingerprint():
    root=Path(__file__).parents[1]
    paths=sorted(root.rglob('*.py'))
    h=hashlib.sha256()
    for path in paths:
        h.update(str(path.relative_to(root)).encode())
        h.update(path.read_bytes())
    return h.hexdigest()


def specification(purpose, round_number, scenario='normal', monitor_window=0):
    if purpose not in {'promotion','monitor'} or not isinstance(round_number,int) or not 0<=round_number<1000:
        raise ValueError('invalid evaluation scope')
    if scenario not in {'normal','context_drift'} or (purpose=='promotion' and scenario!='normal'):
        raise ValueError('unsupported evaluation scenario')
    if not isinstance(monitor_window,int) or not 0<=monitor_window<32 or (purpose=='promotion' and monitor_window):
        raise ValueError('invalid monitoring window')
    start=1000+round_number*100 if purpose=='promotion' else 100000+round_number*10000+monitor_window*100
    evaluation=tuple(Case(env,seed,'heldout' if purpose=='promotion' else 'monitor',scenario=='context_drift')
                     for seed in range(start,start+6) for env in ENVIRONMENTS)
    return manifest('development',range(3)),evaluation
