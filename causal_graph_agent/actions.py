"""Serializable, bounded worker operations. No eval, pickle or shell payloads."""
import time
import math

ACTIONS={'constant','add','multiply','sleep','fail'}


def execute(spec,inputs):
    name=spec['action']
    args=spec.get('args',{})
    if name not in ACTIONS: raise ValueError('unknown worker action')
    if name=='fail': raise RuntimeError('injected worker failure')
    if name=='sleep':
        delay=args.get('seconds',.01)
        if not isinstance(delay,(int,float)) or not math.isfinite(delay) or not 0<=delay<=2:
            raise ValueError('sleep outside worker limit')
        time.sleep(delay)
        value=args.get('value',True)
    elif name=='constant': value=args.get('value')
    elif name=='add': value=sum(inputs[k] for k in sorted(inputs))
    else: value=math.prod(inputs[k] for k in sorted(inputs))*args.get('factor',1)
    return {key:value for key in spec.get('writes',[])}
