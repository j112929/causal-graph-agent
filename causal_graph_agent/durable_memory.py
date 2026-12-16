"""Versioned SQLite experience lifecycle with evidence validation and rollback."""
import json
import sqlite3
import uuid
from dataclasses import asdict
from .memory import Experience, Memory
from .causal import Evidence

TRANSITIONS={'CANDIDATE':{'EXPERIMENTALLY_SUPPORTED','REVOKED'},
 'EXPERIMENTALLY_SUPPORTED':{'VALIDATED','REVOKED'},'VALIDATED':{'ACTIVE','REVOKED'},
 'ACTIVE':{'DEPRECATED','REVOKED'},'DEPRECATED':{'REVOKED'},'REVOKED':set()}


class DurableMemory:
    def __init__(self,path):
        self.db=sqlite3.connect(path)
        self.db.execute('PRAGMA synchronous=FULL')
        self.db.execute('PRAGMA journal_mode=WAL')
        self.db.execute('CREATE TABLE IF NOT EXISTS experience (id TEXT, version INTEGER, body TEXT, PRIMARY KEY(id,version))')

    def list(self):
        return [json.loads(r[0]) for r in self.db.execute('SELECT body FROM experience e WHERE version=(SELECT max(version) FROM experience WHERE id=e.id) ORDER BY id')]

    def get(self,key,version=None):
        row=self.db.execute('SELECT body FROM experience WHERE id=? '+('ORDER BY version DESC LIMIT 1' if version is None else 'AND version=?'),
            (key,) if version is None else (key,version)).fetchone()
        if row is None: raise ValueError('unknown memory record')
        return json.loads(row[0])

    def history(self,key):
        return [json.loads(r[0]) for r in self.db.execute('SELECT body FROM experience WHERE id=? ORDER BY version',(key,))]

    def _save(self,record):
        self.db.execute('INSERT INTO experience VALUES (?,?,?)',(record['id'],record['version'],json.dumps(record,allow_nan=False)))

    def create(self,experience,category='causal'):
        if category not in {'episodic','reflection','causal','skill'}: raise ValueError('unknown memory category')
        # Creation always starts untrusted, regardless of caller-supplied status.
        body=asdict(experience)
        body.update({'id':str(uuid.uuid4()),'category':category,'verification_status':'CANDIDATE','version':1,'history':['CANDIDATE']})
        with self.db: self._save(body)
        return body

    def _validate(self,record):
        allowed=Experience.__dataclass_fields__
        fields={key:value for key,value in record.items() if key in allowed}
        fields['intervention_evidence']=[Evidence(**e) for e in fields['intervention_evidence']]
        for e in fields['intervention_evidence']:
            if not e.outcomes or len(e.outcomes)!=len(e.seeds) or len(set(e.seeds))!=len(e.seeds) or not e.reproducible or not isinstance(e.baseline,bool) or any(not isinstance(o,bool) for o in e.outcomes):
                raise ValueError('invalid or non-reproducible experimental evidence')
        Memory().activate(Experience(**fields))

    def transition(self,key,base_version,status):
        self.db.execute('BEGIN IMMEDIATE')
        try:
            record=self.get(key)
            if record['version']!=base_version: raise ValueError('stale memory version')
            if status not in TRANSITIONS[record['verification_status']]: raise ValueError('invalid lifecycle transition')
            if status in {'EXPERIMENTALLY_SUPPORTED','VALIDATED','ACTIVE'}: self._validate(record)
            if status=='ACTIVE':
                for other in self.list():
                    if other['id']!=key and other['verification_status']=='ACTIVE' and other['environment_version']==record['environment_version'] and other['applicability_conditions']==record['applicability_conditions'] and other['action']==record['action'] and other['observed_outcome']!=record['observed_outcome']:
                        raise ValueError('contradictory active experience')
            record['verification_status']=status
            record['version']+=1
            record['history'].append(status)
            self._save(record)
            self.db.commit()
            return record
        except BaseException:
            self.db.rollback()
            raise

    def retrieve(self,context):
        return [r for r in self.list() if r['verification_status']=='ACTIVE' and
                context.get('environment_version')==r['environment_version'] and
                all(context.get(k)==v for k,v in r['applicability_conditions'].items())]

    def invalidate_drift(self,environment_version):
        return [self.transition(r['id'],r['version'],'DEPRECATED') for r in self.list()
                if r['verification_status']=='ACTIVE' and r['environment_version']!=environment_version]

    def rollback(self,key,base_version,target_version):
        # Rollback never resurrects revoked trust. Copy historical content into a
        # new candidate requiring fresh validation before it can become active.
        self.db.execute('BEGIN IMMEDIATE')
        try:
            current=self.get(key)
            if current['version']!=base_version: raise ValueError('stale memory version')
            record=self.get(key,target_version)
            record.update({'version':base_version+1,'verification_status':'CANDIDATE',
                'history':current['history']+['ROLLBACK_TO_CANDIDATE'],'rollback_source':target_version})
            self._save(record)
            self.db.commit()
            return record
        except BaseException:
            self.db.rollback()
            raise

    def close(self): self.db.close()
