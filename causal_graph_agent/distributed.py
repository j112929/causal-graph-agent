"""Durable single-coordinator scheduling for remote workers.

SQLite serializes ownership; workers communicate over the authenticated API.
Execution is at-least-once, commits are fenced. No shared Python callables cross
worker boundaries. The action registry is the serializable adapter contract.
"""
from contextlib import contextmanager
import copy
import json
import math
import sqlite3
import time
import uuid
from .actions import ACTIONS
from .runtime import Graph, Task


def encode(value): return json.dumps(value,sort_keys=True,separators=(',',':'),allow_nan=False)


def validate(nodes):
    if not nodes or len(nodes)>100: raise ValueError('graph size outside limit')
    tasks=[]
    for node in nodes:
        if not isinstance(node.get('id'),str) or not node['id'] or len(node['id'])>100: raise ValueError('invalid task ID')
        for field in ('reads','writes','dependencies'):
            if not isinstance(node.get(field,[]),list) or any(not isinstance(v,str) for v in node.get(field,[])): raise ValueError('task sets must contain string keys')
        if node.get('action') not in ACTIONS: raise ValueError('unregistered action')
        if not 0<node.get('timeout',5)<=60 or not 0<=node.get('retries',1)<=5: raise ValueError('task limits exceeded')
        if not isinstance(node.get('retries',1),int): raise ValueError('integer retries required')
        resources=node.get('resources',{'cpu':1})
        if not resources or any(k not in {'cpu','memory_mb'} or not isinstance(v,(int,float)) or not math.isfinite(v) or v<=0 for k,v in resources.items()): raise ValueError('invalid resources')
        if len(set(node.get('writes',[])))!=len(node.get('writes',[])): raise ValueError('duplicate writes')
        tasks.append(Task(node['id'],None,set(node.get('dependencies',[])),set(node.get('reads',[])),set(node.get('writes',[]))))
    graph=Graph(tasks)
    producers={}
    for node in nodes:
        for key in node.get('writes',[]):
            if key in producers: raise ValueError('distributed state keys require a unique producer')
            producers[key]=node['id']
    for node in nodes:
        ancestors=set(node.get('dependencies',[]))
        while True:
            more={d for key in ancestors for d in graph.tasks[key].dependencies}
            if more<=ancestors: break
            ancestors|=more
        for key in node.get('reads',[]):
            if key in producers and producers[key]!=node['id'] and producers[key] not in ancestors:
                raise ValueError('state producer must be a dependency of its reader')
    encode(nodes)


class Coordinator:
    def __init__(self,path,*,lease_seconds=1,max_pending=100,max_inflight=4,experiment_slots=1,clock=time.time,observer=None):
        if not 0<lease_seconds<=60 or max_pending<1 or max_inflight<2 or not 0<experiment_slots<max_inflight:
            raise ValueError('invalid coordinator limits')
        self.db=sqlite3.connect(path)
        self.db.execute('PRAGMA journal_mode=WAL')
        self.db.execute('PRAGMA synchronous=FULL')
        self.db.executescript('''
        CREATE TABLE IF NOT EXISTS cluster_runs (id TEXT PRIMARY KEY, body TEXT);
        CREATE TABLE IF NOT EXISTS cluster_workers (id TEXT PRIMARY KEY, body TEXT);
        CREATE TABLE IF NOT EXISTS cluster_events (seq INTEGER PRIMARY KEY, id TEXT UNIQUE, run_id TEXT, body TEXT);
        CREATE TABLE IF NOT EXISTS cluster_config (body TEXT);
        ''')
        self.clock,self.observer=clock,observer
        self.limits={'lease_seconds':lease_seconds,'max_pending':max_pending,'max_inflight':max_inflight,'experiment_slots':experiment_slots}
        row=self.db.execute('SELECT body FROM cluster_config').fetchone()
        if row and json.loads(row[0])!=self.limits: raise ValueError('coordinator configuration mismatch')
        if not row:
            with self.db: self.db.execute('INSERT INTO cluster_config VALUES (?)',(encode(self.limits),))

    @contextmanager
    def transaction(self):
        self.db.execute('BEGIN IMMEDIATE')
        try:
            yield
            self.db.commit()
        except BaseException:
            self.db.rollback()
            raise

    def _event(self,run,kind,**fields):
        event={'type':kind,'run_id':run['id'],'graph_version':run['version'],'state_version':run['state_version'],
               'experiment_id':run['id'] if run['namespace']=='experiment' else None,
               **{k:v for k,v in run['metadata'].items() if k in {'policy_version','causal_variable_id','hypothesis_id','intervention_id','reflection_id'}},'time':self.clock(),**fields}
        self.db.execute('INSERT INTO cluster_events(id,run_id,body) VALUES (?,?,?)',(str(uuid.uuid4()),run['id'],encode(event)))

    def events(self,key,after=0):
        return [{'sequence':seq,**json.loads(body)} for seq,body in self.db.execute(
            'SELECT seq,body FROM cluster_events WHERE run_id=? AND seq>? ORDER BY seq',(key,after))]

    def _save(self,run): self.db.execute('INSERT OR REPLACE INTO cluster_runs VALUES (?,?)',(run['id'],encode(run)))
    def get(self,key):
        row=self.db.execute('SELECT body FROM cluster_runs WHERE id=?',(key,)).fetchone()
        if not row: raise ValueError('unknown run')
        return json.loads(row[0])
    def runs(self): return [json.loads(row[0]) for row in self.db.execute('SELECT body FROM cluster_runs ORDER BY rowid')]
    def workers(self): return [json.loads(row[0]) for row in self.db.execute('SELECT body FROM cluster_workers')]
    def _worker(self,key,session):
        row=self.db.execute('SELECT body FROM cluster_workers WHERE id=?',(key,)).fetchone()
        if not row: raise PermissionError('unregistered worker')
        worker=json.loads(row[0])
        if worker['session']!=session: raise PermissionError('stale worker session')
        return worker

    def submit(self,nodes,state=None,namespace='production',metadata=None):
        validate(nodes)
        if namespace not in {'production','experiment'}: raise ValueError('unknown namespace')
        state=copy.deepcopy(state or {})
        encode(state)
        with self.transaction():
            pending=sum(t['status'] in {'PENDING','RUNNING'} for run in self.runs() for t in run['tasks'].values())
            if pending+len(nodes)>self.limits['max_pending']: raise ValueError('backpressure: queue capacity exceeded')
            run={'id':str(uuid.uuid4()),'version':1,'state_version':0,'state':state,
                 'key_versions':{k:0 for k in state},'namespace':namespace,'metadata':metadata or {},'tasks':{}}
            for spec in nodes:
                run['tasks'][spec['id']]={'spec':copy.deepcopy(spec),'status':'PENDING','attempts':0,
                    'generation':1,'action_id':str(uuid.uuid4()),'lease':None,'completion':None}
            self._save(run)
            self._event(run,'run_submitted',nodes=nodes,namespace=namespace)
        return run

    def register(self,key,resources=None,namespaces=None):
        resources=resources or {'cpu':1}
        namespaces=namespaces or ['production']
        if not isinstance(key,str) or not key or len(key)>100: raise ValueError('invalid worker ID')
        if any(k not in {'cpu','memory_mb'} or not isinstance(v,(int,float)) or not math.isfinite(v) or v<=0 for k,v in resources.items()): raise ValueError('invalid capacity')
        if not set(namespaces)<={'production','experiment'} or not namespaces: raise ValueError('invalid worker namespaces')
        worker={'id':key,'session':str(uuid.uuid4()),'resources':resources,'namespaces':namespaces,'registered_at':self.clock()}
        with self.transaction(): self.db.execute('INSERT OR REPLACE INTO cluster_workers VALUES (?,?)',(key,encode(worker)))
        return worker

    def _refresh(self,run):
        for key,task in run['tasks'].items():
            lease=task['lease']
            if task['status']=='RUNNING' and lease['expires_at']<=self.clock():
                task['status']='PENDING' if task['attempts']<=task['spec'].get('retries',1) else 'FAILED'
                task['lease']=None
                self._event(run,'lease_expired',task_id=key,worker_id=lease['worker_id'],lease_token=lease['token'])
        while True:
            blocked=[t for t in run['tasks'].values() if t['status']=='PENDING' and any(
                run['tasks'][d]['status'] in {'FAILED','BLOCKED','CANCELLED'} for d in t['spec'].get('dependencies',[]))]
            if not blocked: break
            for task in blocked:
                task['status']='BLOCKED'
                self._event(run,'task_blocked',task_id=task['spec']['id'])

    def claim(self,worker_id,session):
        with self.transaction():
            worker=self._worker(worker_id,session)
            runs=self.runs()
            for run in runs:
                self._refresh(run)
                self._save(run)
            running=[(run,t) for run in runs for t in run['tasks'].values() if t['status']=='RUNNING']
            if len(running)>=self.limits['max_inflight']: return None
            used={name:sum(t['spec'].get('resources',{'cpu':1}).get(name,0) for _,t in running
                          if t['lease']['worker_id']==worker_id) for name in worker['resources']}
            for run in runs:
                if run['namespace'] not in worker['namespaces']: continue
                slots=self.limits['experiment_slots'] if run['namespace']=='experiment' else self.limits['max_inflight']-self.limits['experiment_slots']
                if sum(r['namespace']==run['namespace'] for r,_ in running)>=slots: continue
                for key,task in run['tasks'].items():
                    spec=task['spec']
                    if task['status']!='PENDING' or any(run['tasks'][d]['status']!='SUCCEEDED' for d in spec.get('dependencies',[])): continue
                    requirements=spec.get('resources',{'cpu':1})
                    if any(value+used.get(name,0)>worker['resources'].get(name,0) for name,value in requirements.items()): continue
                    reads,writes=set(spec.get('reads',[])),set(spec.get('writes',[]))
                    if any((writes & (set(t['spec'].get('reads',[]))|set(t['spec'].get('writes',[]))) or
                           (set(t['spec'].get('writes',[])) & reads)) for r,t in running if r['id']==run['id']): continue
                    task['status']='RUNNING'
                    task['attempts']+=1
                    lease={'token':str(uuid.uuid4()),'worker_id':worker_id,'session':session,
                           'graph_version':run['version'],'generation':task['generation'],
                           'expires_at':self.clock()+min(self.limits['lease_seconds'],spec.get('timeout',5)),
                           'deadline':self.clock()+spec.get('timeout',5),'renewal_interval':max(.01,self.limits['lease_seconds']/3),
                           'versions':{k:run['key_versions'].get(k,-1) for k in reads|writes}}
                    task['lease']=lease
                    self._save(run)
                    self._event(run,'task_started',task_id=key,action_id=task['action_id'],worker_id=worker_id,lease_token=lease['token'])
                    return {'run_id':run['id'],'task_id':key,'spec':spec,'action_id':task['action_id'],
                        'lease':lease,'inputs':{k:copy.deepcopy(run['state'][k]) for k in reads if k in run['state']}}
        return None

    def _leased(self,run,key,worker_id,session,token):
        self._worker(worker_id,session)
        task=run['tasks'][key]
        lease=task['lease']
        if task['status']!='RUNNING' or not lease or lease['token']!=token or lease['worker_id']!=worker_id or lease['session']!=session or lease['expires_at']<=self.clock() or lease['graph_version']!=run['version'] or lease['generation']!=task['generation']:
            raise PermissionError('stale or expired task lease')
        return task,lease

    def heartbeat(self,run_id,task_id,worker_id,session,token):
        with self.transaction():
            run=self.get(run_id)
            task,lease=self._leased(run,task_id,worker_id,session,token)
            lease['expires_at']=min(self.clock()+self.limits['lease_seconds'],lease['deadline'])
            self._save(run)
            return lease

    def complete(self,run_id,task_id,worker_id,session,token,outputs=None,error=None):
        payload=encode({'outputs':outputs,'error':error})
        with self.transaction():
            run=self.get(run_id)
            self._worker(worker_id,session)
            task=run['tasks'][task_id]
            if task.get('completion')=={'worker_id':worker_id,'session':session,'token':token,'payload':payload}:
                return {'applied':False,'status':task['status']}
            task,lease=self._leased(run,task_id,worker_id,session,token)
            if any(run['key_versions'].get(k,-1)!=v for k,v in lease['versions'].items()):
                raise PermissionError('stale input state')
            if error is None:
                if not isinstance(outputs,dict) or set(outputs)!=set(task['spec'].get('writes',[])): raise ValueError('undeclared result writes')
                encode(outputs)
                run['state_version']+=1
                for key,value in outputs.items():
                    run['state'][key]=value
                    run['key_versions'][key]=run['key_versions'].get(key,-1)+1
                task['status']='SUCCEEDED'
            else: task['status']='PENDING' if task['attempts']<=task['spec'].get('retries',1) else 'FAILED'
            task['completion']={'worker_id':worker_id,'session':session,'token':token,'payload':payload}
            task['lease']=None
            self._event(run,'task_finished',task_id=task_id,status=task['status'],outputs=outputs,error=error,action_id=task['action_id'],worker_id=worker_id,lease_token=token)
            self._refresh(run)
            self._save(run)
            return {'applied':True,'status':task['status']}

    def patch(self,key,base_version,operations,changes=None):
        with self.transaction():
            run=self.get(key)
            if run['version']!=base_version: raise ValueError('stale graph version')
            tasks=run['tasks']
            affected=set()
            removed_writes=set()
            for op in operations:
                task_id=op['task_id']
                kind=op['operation']
                if kind=='ADD_NODE':
                    if task_id in tasks or op['node']['id']!=task_id: raise ValueError('invalid node addition')
                    tasks[task_id]={'spec':op['node'],'status':'PENDING','attempts':0,'generation':0,'lease':None,'completion':None,'action_id':str(uuid.uuid4())}
                    affected.add(task_id)
                elif kind=='REMOVE_NODE':
                    removed_writes.update(tasks[task_id]['spec'].get('writes',[]))
                    del tasks[task_id]
                elif kind in {'ADD_EDGE','REMOVE_EDGE'}:
                    deps=set(tasks[task_id]['spec'].get('dependencies',[]))
                    if kind=='ADD_EDGE': deps.add(op['dependency'])
                    else: deps.remove(op['dependency'])
                    tasks[task_id]['spec']['dependencies']=sorted(deps)
                    affected.add(task_id)
                elif kind=='INVALIDATE_NODE':
                    if task_id not in tasks: raise ValueError('unknown task')
                    affected.add(task_id)
                else: raise ValueError('unsupported graph patch operation')
            validate([t['spec'] for t in tasks.values()])
            changes=changes or {}
            encode(changes)
            for state_key in removed_writes-set(changes):
                run['state'].pop(state_key,None)
                run['key_versions'][state_key]=run['key_versions'].get(state_key,-1)+1
            for state_key,value in changes.items():
                run['state'][state_key]=value
                run['key_versions'][state_key]=run['key_versions'].get(state_key,-1)+1
            affected|={k for k,t in tasks.items() if (set(t['spec'].get('reads',[]))|set(t['spec'].get('writes',[]))) & (set(changes)|removed_writes)}
            while True:
                more={k for k,t in tasks.items() if set(t['spec'].get('dependencies',[])) & affected}
                if more<=affected: break
                affected|=more
            # A new graph version fences all in-flight workers. Preserve logical
            # action IDs for unaffected retries, regenerate affected generations.
            for task_id,t in tasks.items():
                if task_id in affected:
                    t.update({'status':'PENDING','attempts':0,'generation':t['generation']+1,
                              'action_id':str(uuid.uuid4()),'lease':None,'completion':None})
                elif t['status']=='RUNNING': t.update({'status':'PENDING','lease':None,'attempts':max(0,t['attempts']-1)})
            run['version']+=1
            run['state_version']+=1
            self._save(run)
            self._event(run,'graph_patch',operations=operations,changes=changes,invalidated=sorted(affected))
            return run

    def cancel(self,key,task_id=None):
        with self.transaction():
            run=self.get(key)
            affected=set(run['tasks']) if task_id is None else {task_id}
            if not affected<=run['tasks'].keys(): raise ValueError('unknown task')
            while True:
                more={k for k,t in run['tasks'].items() if set(t['spec'].get('dependencies',[])) & affected}
                if more<=affected: break
                affected|=more
            for task_id in affected:
                task=run['tasks'][task_id]
                if task['status']!='SUCCEEDED': task.update({'status':'CANCELLED','lease':None})
            self._save(run)
            self._event(run,'tasks_cancelled',task_ids=sorted(affected))
            return run

    def export_events(self,key):
        if self.observer:
            for event in self.events(key): self.observer.record(event)
    def close(self): self.db.close()
