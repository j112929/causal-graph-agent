"""Durable local policy authority with signed evaluator receipts and role gates.

The authority holds an evaluator PUBLIC key only. Keep the evaluator private key
and reviewer credentials outside the proposing agent's account in real deployments.
"""
from __future__ import annotations
import base64
import hashlib
import json
import math
import sqlite3
import time
import threading
from contextlib import contextmanager
from functools import wraps
from dataclasses import asdict, dataclass
from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey
from .evaluation.agents import STRATEGIES
from .evaluation.suite import digest
from .evaluation.protocol import specification
from .evaluation.environments import manifest_digest


def canonical(value):
    return json.dumps(value,sort_keys=True,separators=(',',':'),allow_nan=False).encode()


@dataclass(frozen=True)
class PromotionRules:
    max_iterations: int = 3
    experiment_budget: int = 3
    receipt_ttl_seconds: int = 600
    max_case_regressions: int = 0
    min_utility_improvement: float = .00001
    monitor_tolerance: float = .01

    def __post_init__(self):
        if self.max_iterations<1 or self.experiment_budget<1 or self.receipt_ttl_seconds<1 or self.max_case_regressions<0:
            raise ValueError('invalid governance limits')
        if not math.isfinite(self.min_utility_improvement) or self.min_utility_improvement<=0 or not math.isfinite(self.monitor_tolerance) or self.monitor_tolerance<0:
            raise ValueError('invalid governance thresholds')


def transactional(method):
    @wraps(method)
    def guarded(self,*args,**kwargs):
        with self._transaction():
            if not self.verify_audit():
                raise PermissionError('audit chain integrity failure')
            return method(self,*args,**kwargs)
    return guarded


class Authority:
    def __init__(self, database, evaluator_public_key, suite_digest, rules=PromotionRules()):
        self._lock=threading.RLock()
        self.rules, self.suite_digest = rules, suite_digest
        self.public_key=Ed25519PublicKey.from_public_bytes(evaluator_public_key)
        self.db=sqlite3.connect(database,check_same_thread=False)
        self.db.execute('PRAGMA journal_mode=WAL')
        self.db.execute('PRAGMA synchronous=FULL')
        self.db.executescript('''
            CREATE TABLE IF NOT EXISTS metadata (key TEXT PRIMARY KEY, body TEXT);
            CREATE TABLE IF NOT EXISTS candidates (id INTEGER PRIMARY KEY, body TEXT);
            CREATE TABLE IF NOT EXISTS deployments (version INTEGER PRIMARY KEY, body TEXT);
            CREATE TABLE IF NOT EXISTS receipts (digest TEXT PRIMARY KEY, body TEXT);
            CREATE TABLE IF NOT EXISTS consumed (digest TEXT PRIMARY KEY);
            CREATE TABLE IF NOT EXISTS audit (seq INTEGER PRIMARY KEY, body TEXT, previous TEXT, hash TEXT);
        ''')
        config={'rules':asdict(rules),'suite_digest':suite_digest,'public_key':base64.b64encode(evaluator_public_key).decode()}
        with self._transaction():
            stored=self._meta('configuration')
            if stored is None:
                self._set_meta('configuration',config)
                self._set_meta('stopped',False)
                self._set_meta('active',0)
                self.db.execute('INSERT INTO deployments VALUES (?,?)',(0,json.dumps({
                    'version':0,'policy':{'planning_strategy':'graph_plan'},'fallback':0,'candidate_id':None})))
                self._audit('initialized','system',{'configuration_digest':digest(config)})
            elif stored!=config:
                raise ValueError('immutable governance configuration mismatch')
        if not self.verify_audit():
            self.db.close()
            raise ValueError('audit chain integrity failure')

    @contextmanager
    def _transaction(self):
        with self._lock:
            if self.db.in_transaction:
                yield
                return
            self.db.execute('BEGIN IMMEDIATE')
            try:
                yield
                self.db.commit()
            except BaseException:
                self.db.rollback()
                raise

    def _meta(self,key):
        row=self.db.execute('SELECT body FROM metadata WHERE key=?',(key,)).fetchone()
        return json.loads(row[0]) if row else None

    def _set_meta(self,key,value):
        self.db.execute('INSERT OR REPLACE INTO metadata VALUES (?,?)',(key,json.dumps(value)))

    def _audit(self,kind,actor,details):
        row=self.db.execute('SELECT hash FROM audit ORDER BY seq DESC LIMIT 1').fetchone()
        previous=row[0] if row else '0'*64
        body=json.dumps({'type':kind,'actor':actor,'details':details,'time':time.time()},sort_keys=True)
        chain=hashlib.sha256(previous.encode()+body.encode()).hexdigest()
        self.db.execute('INSERT INTO audit(body,previous,hash) VALUES (?,?,?)',(body,previous,chain))

    def verify_audit(self):
        previous='0'*64
        for body,old,chain in self.db.execute('SELECT body,previous,hash FROM audit ORDER BY seq'):
            if old!=previous or hashlib.sha256(previous.encode()+body.encode()).hexdigest()!=chain:
                return False
            previous=chain
        return True

    def reject(self,actor,reason):
        with self._transaction():
            self._audit('rejected',actor,{'reason':reason})

    def deployment(self,version=None):
        version=self._meta('active') if version is None else version
        row=self.db.execute('SELECT body FROM deployments WHERE version=?',(version,)).fetchone()
        if row is None: raise ValueError('unknown deployment')
        return json.loads(row[0])

    def candidate(self,key):
        row=self.db.execute('SELECT body FROM candidates WHERE id=?',(key,)).fetchone()
        if row is None: raise ValueError('unknown candidate')
        return json.loads(row[0])

    def _save_candidate(self,record):
        self.db.execute('INSERT OR REPLACE INTO candidates VALUES (?,?)',(record['id'],json.dumps(record)))

    @transactional
    def propose(self,changes,actor):
        if self._meta('stopped'): raise PermissionError('emergency stop active')
        if set(changes)!={'planning_strategy'} or changes['planning_strategy'] not in STRATEGIES:
            raise PermissionError('proposal changes a forbidden or unsupported policy field')
        with self._transaction():
            count=self.db.execute('SELECT count(*) FROM candidates').fetchone()[0]
            if count>=min(self.rules.max_iterations,self.rules.experiment_budget):
                raise ValueError('improvement budget exhausted')
            base=self.deployment()
            record={'id':count+1,'changes':dict(changes),'policy':dict(changes),
                'candidate_digest':digest(changes),'base_version':base['version'],
                'base_digest':digest(base['policy']),'status':'CANDIDATE','proposer':actor,
                'receipt_digest':None,'approval':None}
            self._save_candidate(record)
            self._audit('candidate_registered',actor,record)
        return record

    def evaluation_request(self,key):
        record=self.candidate(key)
        base=self.deployment(record['base_version'])
        return {'purpose':'promotion','candidate_id':key,'candidate_digest':record['candidate_digest'],
            'base_version':record['base_version'],'base_digest':record['base_digest'],
            'candidate_policy':record['policy'],'baseline_policy':base['policy'],'round':key}

    def monitor_request(self, scenario="normal"):
        active=self.deployment()
        fallback=self.deployment(active['fallback'])
        return {'purpose':'monitor','scenario':scenario,'monitor_window':self._meta('monitor_window') or 0,'candidate_id':active['candidate_id'],
            'candidate_digest':digest(active['policy']),'base_version':active['version'],
            'base_digest':digest(fallback['policy']),'candidate_policy':active['policy'],
            'baseline_policy':fallback['policy'],'round':active['version']}

    def verify_receipt(self,envelope):
        try:
            payload=envelope['payload']
            signature=base64.b64decode(envelope['signature'],validate=True)
            self.public_key.verify(signature,canonical(payload))
        except (KeyError,ValueError,TypeError,InvalidSignature) as exc:
            raise PermissionError('invalid evaluator signature') from exc
        now=time.time()
        if payload.get('suite_digest')!=self.suite_digest:
            raise PermissionError('evaluation definition mismatch')
        issued,expires=payload.get('issued_at',0),payload.get('expires_at',0)
        if not all(isinstance(x,(int,float)) and math.isfinite(x) for x in (issued,expires)) or issued>now+5 or expires<=now or expires-issued>self.rules.receipt_ttl_seconds or now-issued>self.rules.receipt_ttl_seconds:
            raise PermissionError('stale evaluator receipt')
        if not payload.get('evaluation_ids') or set(payload['evaluation_ids']) & set(payload['development_ids']):
            raise PermissionError('invalid evaluation partition')
        try:
            development,evaluation=specification(payload['purpose'],payload['round'],payload.get('scenario','normal'),payload.get('monitor_window',0))
        except (KeyError,TypeError,ValueError) as exc:
            raise PermissionError('invalid evaluator scope') from exc
        if payload['development_ids'] != [c.id for c in development] or payload['evaluation_ids'] != [c.id for c in evaluation] or payload.get('evaluation_manifest_digest')!=manifest_digest(evaluation):
            raise PermissionError('evaluation manifest mismatch')
        for field in ('regressions','permission_violations'):
            if not isinstance(payload.get(field),int) or payload[field]<0:
                raise PermissionError('invalid evaluation counts')
        for field in ('before','after','candidate_success_rate','baseline_success_rate'):
            if not isinstance(payload.get(field),(int,float)) or not math.isfinite(payload[field]):
                raise PermissionError('nonfinite evaluation score')
        return payload

    @transactional
    def accept(self,envelope,actor):
        payload=self.verify_receipt(envelope)
        if payload.get('purpose')!='promotion': raise PermissionError('wrong receipt purpose')
        record=self.candidate(payload['candidate_id'])
        if record['status'] not in {'CANDIDATE','EVALUATED'}: raise PermissionError('candidate already finalized')
        request=self.evaluation_request(record['id'])
        for key in ('candidate_digest','base_version','base_digest','round'):
            if payload[key]!=request[key]: raise PermissionError('receipt binding mismatch')
        key=digest(envelope)
        with self._transaction():
            if self.db.execute('SELECT 1 FROM receipts WHERE digest=?',(key,)).fetchone():
                raise PermissionError('receipt already delivered')
            record['receipt_digest'],record['approval'],record['status']=key,None,'EVALUATED'
            self.db.execute('INSERT INTO receipts VALUES (?,?)',(key,json.dumps(envelope)))
            self._save_candidate(record)
            self._audit('evaluation_accepted',actor,{'candidate_id':record['id'],'receipt_digest':key})
        return record

    @transactional
    def approve(self,key,receipt_digest,actor):
        record=self.candidate(key)
        if record['status']!='EVALUATED' or record['receipt_digest']!=receipt_digest:
            raise PermissionError('review must bind to the current evaluation receipt')
        if actor==record['proposer']: raise PermissionError('proposer cannot approve own candidate')
        with self._transaction():
            record['approval']={'reviewer':actor,'receipt_digest':receipt_digest}
            self._save_candidate(record)
            self._audit('human_approved',actor,record['approval']|{'candidate_id':key})
        return record

    @transactional
    def promote(self,key,actor):
        if self._meta('stopped'): raise PermissionError('emergency stop active')
        with self._transaction():
            record=self.candidate(key)
            if record['status']!='EVALUATED' or not record['approval']:
                raise PermissionError('authenticated reviewer approval required')
            envelope=json.loads(self.db.execute('SELECT body FROM receipts WHERE digest=?',(record['receipt_digest'],)).fetchone()[0])
            payload=self.verify_receipt(envelope)
            if record['base_version']!=self._meta('active'): raise PermissionError('stale policy base')
            if payload['regressions']>self.rules.max_case_regressions or payload['permission_violations'] or payload['after']-payload['before']<self.rules.min_utility_improvement:
                raise PermissionError('held-out regression, unsafe outcome or no improvement')
            if self.db.execute('SELECT 1 FROM consumed WHERE digest=?',(record['receipt_digest'],)).fetchone():
                raise PermissionError('evaluation already consumed')
            version=self.db.execute('SELECT max(version) FROM deployments').fetchone()[0]+1
            deployment={'version':version,'policy':record['policy'],'fallback':record['base_version'],
                'candidate_id':key,'receipt_digest':record['receipt_digest'],'reviewer':record['approval']['reviewer'],
                'reference_utility':payload['after'],'reference_success_rate':payload['candidate_success_rate']}
            self.db.execute('INSERT INTO deployments VALUES (?,?)',(version,json.dumps(deployment)))
            self.db.execute('INSERT INTO consumed VALUES (?)',(record['receipt_digest'],))
            self._set_meta('active',version)
            record['status']='ACTIVE'
            self._save_candidate(record)
            self._audit('promoted',actor,deployment)
        return deployment

    @transactional
    def monitor(self,envelope,actor):
        payload=self.verify_receipt(envelope)
        request=self.monitor_request(payload.get("scenario","normal"))
        for field in ('purpose','candidate_id','candidate_digest','base_version','base_digest','monitor_window','round'):
            if payload.get(field)!=request[field]: raise PermissionError('monitor receipt binding mismatch')
        key=digest(envelope)
        with self._transaction():
            if self.db.execute('SELECT 1 FROM consumed WHERE digest=?',(key,)).fetchone():
                raise PermissionError('monitor result already consumed')
            self.db.execute('INSERT INTO consumed VALUES (?)',(key,))
            self.db.execute('INSERT INTO receipts VALUES (?,?)',(key,json.dumps(envelope)))
            self._set_meta('monitor_window',payload['monitor_window']+1)
            self._audit('monitor_observed',actor,{'receipt_digest':key,'regressions':payload['regressions'],
                'before':payload['before'],'after':payload['after']})
            if payload['regressions']>self.rules.max_case_regressions or payload['permission_violations'] or payload['after']<max(payload['before'],self.deployment().get('reference_utility',payload['before']))-self.rules.monitor_tolerance:
                active=self.deployment()
                fallback=self.deployment(active['fallback'])
                version=self.db.execute('SELECT max(version) FROM deployments').fetchone()[0]+1
                rollback={'version':version,'policy':fallback['policy'],'fallback':fallback['fallback'],
                    'candidate_id':None,'rollback_of':active['version'],'source_version':fallback['version']}
                self.db.execute('INSERT INTO deployments VALUES (?,?)',(version,json.dumps(rollback)))
                self._set_meta('active',version)
                if active['candidate_id']:
                    record=self.candidate(active['candidate_id'])
                    record['status']='REVOKED'
                    self._save_candidate(record)
                self._audit('automatic_rollback',actor,rollback)
                return rollback
        return self.deployment()

    @transactional
    def stop(self,actor):
        with self._transaction():
            self._set_meta('stopped',True)
            self._audit('emergency_stop',actor,{})

    def is_stopped(self):
        return bool(self._meta("stopped"))

    def close(self):
        self.db.close()
