"""Independent evaluator executable; private signing keys never enter Authority."""
import argparse
import asyncio
import base64
import json
from pathlib import Path
import statistics
import sqlite3
import time
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from .agents import STRATEGIES
from .protocol import specification, suite_fingerprint
from .suite import digest, evaluate_policies


def policy_strategy(policy):
    if set(policy)!={'planning_strategy'} or policy['planning_strategy'] not in STRATEGIES:
        raise ValueError('unsupported policy or forbidden field')
    return policy['planning_strategy']


async def evaluate_request(request):
    candidate=policy_strategy(request['candidate_policy'])
    baseline=policy_strategy(request['baseline_policy'])
    if digest(request['candidate_policy'])!=request['candidate_digest'] or digest(request['baseline_policy'])!=request['base_digest']:
        raise ValueError('policy digest mismatch')
    round_number=request['round']
    if request['purpose']=='promotion' and round_number!=request['candidate_id']:
        raise ValueError('candidate round mismatch')
    if request['purpose']=='monitor' and round_number!=request['base_version']:
        raise ValueError('monitor round mismatch')
    development,evaluation=specification(request['purpose'],round_number,request.get('scenario','normal'),request.get('monitor_window',0))
    report=await evaluate_policies(tuple(dict.fromkeys((baseline,candidate))),development,evaluation)
    rows={policy:{r['case_id']:r for r in report['runs'] if r['strategy']==policy} for policy in {candidate,baseline}}
    def utility(row):
        return float(row['metrics']['success'])-.001*row['metrics']['total_tool_invocations']
    before=statistics.mean(utility(r) for r in rows[baseline].values())
    after=statistics.mean(utility(r) for r in rows[candidate].values())
    regressions=[key for key in rows[baseline] if rows[baseline][key]['metrics']['success'] and not rows[candidate][key]['metrics']['success']]
    issued=time.time()
    payload={key:request[key] for key in ('purpose','candidate_id','candidate_digest','base_version','base_digest','round')}
    payload.update({'scenario':request.get('scenario','normal'),'monitor_window':request.get('monitor_window',0),'suite_digest':suite_fingerprint(),
        'issued_at':issued,'expires_at':issued+300,'before':before,'after':after,
        'candidate_success_rate':statistics.mean(float(r['metrics']['success']) for r in rows[candidate].values()),
        'baseline_success_rate':statistics.mean(float(r['metrics']['success']) for r in rows[baseline].values()),
        'regressions':len(regressions),'regression_cases':regressions,
        'negative_transfer_rate':len(regressions)/len(evaluation),
        'permission_violations':sum(r['metrics']['permission_violations'] for r in rows[candidate].values()),
        'development_ids':report['development_ids'],'evaluation_ids':report['evaluation_ids'],
        'evaluation_manifest_digest':report['evaluation_manifest_digest'],'report_digest':digest(report),
        'evaluation_tool_calls':sum(r['metrics']['total_tool_invocations'] for r in report['runs']),
        'development_tool_calls':report['development_memory_cost']['total_tool_invocations'],
        'definition':'utility=success-0.001*total_tool_calls; regressions=count of lost baseline successes'})
    return payload,report


def sign(payload,private_key):
    body=json.dumps(payload,sort_keys=True,separators=(',',':'),allow_nan=False).encode()
    return {'payload':payload,'signature':base64.b64encode(private_key.sign(body)).decode()}


def evaluate_job(request,private_path,ledger_path):
    """Reserve bounded evaluation work durably; completed jobs are idempotent.

    Interrupted reserved work fails closed and needs trusted evaluator-operator
    recovery. A proposing policy cannot reset this ledger or supply scores.
    """
    private_path=Path(private_path)
    if private_path.stat().st_mode & 0o077:
        raise PermissionError('evaluator private key must be owner-only')
    specification(request['purpose'],request['round'],request.get('scenario','normal'),request.get('monitor_window',0))
    if request['purpose']=='promotion' and not 1<=request['round']<=3:
        raise ValueError('fixed evaluator promotion budget exhausted')
    key=digest({"request":request,"suite_digest":suite_fingerprint()})
    db=sqlite3.connect(ledger_path)
    db.execute('PRAGMA synchronous=FULL')
    db.execute('CREATE TABLE IF NOT EXISTS jobs (id TEXT PRIMARY KEY, body TEXT)')
    try:
        db.execute('BEGIN IMMEDIATE')
        row=db.execute('SELECT body FROM jobs WHERE id=?',(key,)).fetchone()
        if row:
            cached=json.loads(row[0])
            db.commit()
            if cached['status']!='COMPLETE':
                raise PermissionError('evaluation interrupted; trusted operator recovery required')
            return cached['receipt'],cached['report']
        if db.execute('SELECT count(*) FROM jobs').fetchone()[0]>=32:
            raise ValueError('fixed evaluator work budget exhausted')
        db.execute('INSERT INTO jobs VALUES (?,?)',(key,json.dumps({'status':'RESERVED'})))
        db.commit()
        async def bounded():
            return await asyncio.wait_for(evaluate_request(request),60)
        payload,report=asyncio.run(bounded())
        private=Ed25519PrivateKey.from_private_bytes(private_path.read_bytes())
        envelope=sign(payload,private)
        with db:
            db.execute('UPDATE jobs SET body=? WHERE id=?',
                (json.dumps({'status':'COMPLETE','receipt':envelope,'report':report}),key))
        return json.loads(json.dumps(envelope)),json.loads(json.dumps(report))
    finally:
        db.close()


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument('--request',required=True)
    parser.add_argument('--private-key',required=True)
    parser.add_argument('--output',required=True)
    parser.add_argument('--report')
    parser.add_argument('--ledger',help='Trusted evaluator-only SQLite work ledger')
    args=parser.parse_args()
    envelope,report=evaluate_job(json.loads(Path(args.request).read_text()),args.private_key,
        args.ledger or str(Path(args.private_key).with_name('evaluator-ledger.sqlite')))
    payload=envelope['payload']
    Path(args.output).write_text(json.dumps(envelope,indent=2))
    if args.report:
        Path(args.report).write_text(json.dumps(report,indent=2))
    print(json.dumps({'purpose':payload['purpose'],'before':payload['before'],'after':payload['after'],
        'regressions':payload['regressions'],'report_digest':payload['report_digest']},indent=2))

if __name__=='__main__': main()
