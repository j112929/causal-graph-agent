from __future__ import annotations
import asyncio
import copy
import hashlib
import json
import sqlite3
import uuid
from dataclasses import dataclass, field
from enum import Enum
from pathlib import Path
from typing import Awaitable, Callable


class Status(str, Enum):
    PENDING = 'PENDING'
    READY = 'READY'
    RUNNING = 'RUNNING'
    SUCCEEDED = 'SUCCEEDED'
    FAILED = 'FAILED'
    BLOCKED = 'BLOCKED'
    INVALIDATED = 'INVALIDATED'
    CANCELLED = 'CANCELLED'


def fingerprint(state, keys):
    return hashlib.sha256(json.dumps({k: state.get(k) for k in sorted(keys)}, sort_keys=True).encode()).hexdigest()


@dataclass
class Task:
    id: str
    action: Callable[[dict], Awaitable[dict]]
    dependencies: set[str] = field(default_factory=set)
    reads: set[str] = field(default_factory=set)
    writes: set[str] = field(default_factory=set)
    task_type: str = 'tool'
    precondition: Callable[[dict], bool] = lambda s: True
    success: Callable[[dict], bool] = lambda s: True
    expected_effects: dict = field(default_factory=dict)
    retries: int = 0
    timeout: float = 5
    cost: float = 1
    reusable: bool = True
    status: Status = Status.PENDING
    input_fingerprint: str | None = None
    outputs: dict = field(default_factory=dict)
    state_version: int = 0


class EventLog:
    def __init__(self, path=':memory:'):
        self.db = sqlite3.connect(path)
        self.db.execute('CREATE TABLE IF NOT EXISTS events (seq INTEGER PRIMARY KEY AUTOINCREMENT, id TEXT UNIQUE, body TEXT)')

    def append(self, event, event_id=None):
        with self.db:
            self.db.execute('INSERT OR IGNORE INTO events(id,body) VALUES (?,?)',
                            (event_id or str(uuid.uuid4()), json.dumps(event, sort_keys=True)))

    def replay(self):
        return [json.loads(row[0]) for row in self.db.execute('SELECT body FROM events ORDER BY seq')]


class Graph:
    def __init__(self, tasks, version=1):
        self.tasks = {t.id: t for t in tasks}
        if any(t.cost < 0 or t.timeout <= 0 or t.retries < 0 for t in tasks):
            raise ValueError('invalid task resource configuration')
        if len(self.tasks) != len(tasks):
            raise ValueError('duplicate task ID')
        self.version = version
        self.validate()

    def validate(self):
        visited, active = set(), set()
        def visit(key):
            if key not in self.tasks:
                raise ValueError('missing dependency: ' + key)
            if key in active:
                raise ValueError('cyclic graph')
            if key in visited:
                return
            active.add(key)
            for dep in self.tasks[key].dependencies:
                visit(dep)
            active.remove(key)
            visited.add(key)
        for key in self.tasks:
            visit(key)

    def closure(self, ids):
        affected = set(ids)
        while True:
            extra = {t.id for t in self.tasks.values() if t.dependencies & affected}
            if extra <= affected:
                return affected
            affected |= extra

    def patch(self, base_version, operations, log):
        if base_version != self.version:
            raise ValueError('stale graph version')
        candidate = copy.deepcopy(self)
        changed = set()
        audit = []
        for op, key, value in operations:
            audit.append({'operation': op, 'task_id': key})
            if op == 'ADD_NODE':
                if key in candidate.tasks or value.id != key:
                    raise ValueError('invalid new node')
                candidate.tasks[key] = copy.deepcopy(value)
                changed.add(key)
            elif op == 'REMOVE_NODE':
                del candidate.tasks[key]
            elif op == 'UPDATE_NODE':
                if value.id != key:
                    raise ValueError('task ID mismatch')
                candidate.tasks[key] = copy.deepcopy(value)
                changed.add(key)
            elif op == 'ADD_EDGE':
                candidate.tasks[key].dependencies.add(value)
                changed.add(key)
            elif op == 'REMOVE_EDGE':
                candidate.tasks[key].dependencies.remove(value)
                changed.add(key)
            elif op == 'INVALIDATE_NODE':
                if key not in candidate.tasks:
                    raise ValueError('unknown task')
                changed.add(key)
            else:
                raise ValueError('unsupported patch operation')
        candidate.validate()
        changed = candidate.closure(changed)
        for key in changed:
            candidate.tasks[key].status = Status.INVALIDATED
        candidate.version += 1
        log.append({'type': 'graph_patch', 'graph_version': candidate.version, 'operations': audit, 'invalidated': sorted(changed)})
        self.tasks, self.version = candidate.tasks, candidate.version
        return changed


class Runtime:
    def __init__(self, graph, state=None, log=None, budget=100):
        self.graph, self.state = graph, copy.deepcopy(state or {})
        self.log = log or EventLog()
        self.budget, self.spent, self.state_version = budget, 0, 0
        self.run_id = str(uuid.uuid4())
        self.emit('run_started', state=self.state)

    def emit(self, kind, **data):
        self.log.append({'type': kind, 'run_id': self.run_id, 'graph_version': self.graph.version,
                         'state_version': self.state_version, **copy.deepcopy(data)})

    def invalid(self):
        return self.graph.closure({t.id for t in self.graph.tasks.values()
            if t.status == Status.SUCCEEDED and (not t.reusable or
                t.input_fingerprint != fingerprint(self.state, t.reads))})

    async def run(self):
        for key in self.invalid():
            self.graph.tasks[key].status = Status.INVALIDATED
        async def execute(task, version):
            snapshot = copy.deepcopy(self.state)
            inputs = fingerprint(snapshot, task.reads)
            for attempt in range(task.retries + 1):
                if self.spent + task.cost > self.budget:
                    return task, inputs, None, 'resource budget exhausted', version
                self.spent += task.cost
                self.emit('task_started', task_id=task.id, action_id=f'{self.run_id}:{version}:{task.id}:{attempt}', inputs=snapshot)
                try:
                    if not task.precondition(snapshot):
                        raise ValueError('precondition failed')
                    output = await asyncio.wait_for(task.action(copy.deepcopy(snapshot)), task.timeout)
                    if not set(output) <= task.writes:
                        raise ValueError('undeclared write')
                    if not task.success({**snapshot, **output}):
                        raise ValueError('success criterion failed')
                    return task, inputs, output, None, version
                except Exception as exc:
                    self.emit('attempt_failed', task_id=task.id, error=str(exc))
            return task, inputs, None, 'attempts exhausted', version
        while True:
            pending = [t for t in self.graph.tasks.values() if t.status in {Status.PENDING, Status.INVALIDATED, Status.READY, Status.BLOCKED}]
            ready = []
            for t in pending:
                deps = [self.graph.tasks[d].status for d in t.dependencies]
                if any(d in {Status.FAILED, Status.BLOCKED, Status.CANCELLED} for d in deps):
                    t.status = Status.BLOCKED
                elif all(d == Status.SUCCEEDED for d in deps):
                    t.status = Status.READY
                    if all(not (t.writes & (r.reads | r.writes) or r.writes & t.reads) for r in ready):
                        ready.append(t)
            if not ready:
                break
            version = self.graph.version
            for t in ready:
                t.status = Status.RUNNING
            for task, inputs, output, error, expected in await asyncio.gather(*(execute(t, version) for t in ready)):
                if self.graph.version != expected:
                    self.emit('stale_result_rejected', task_id=task.id)
                    if task.id in self.graph.tasks:
                        self.graph.tasks[task.id].status = Status.INVALIDATED
                    continue
                task.status = Status.FAILED if error else Status.SUCCEEDED
                if not error:
                    self.state.update(copy.deepcopy(output))
                    self.state_version += 1
                    task.input_fingerprint, task.outputs = inputs, output
                    task.state_version = self.state_version
                self.emit('task_finished', task_id=task.id, status=task.status.value, outputs=output, error=error)
        self.emit('run_finished', statuses={k: t.status.value for k,t in self.graph.tasks.items()})
        return all(t.status == Status.SUCCEEDED for t in self.graph.tasks.values())

    def checkpoint(self, path):
        data = {'state': self.state, 'version': self.graph.version, 'state_version': self.state_version,
                'spent': self.spent, 'run_id': self.run_id, 'events': self.log.replay(),
                'tasks': {k: {'status': t.status.value, 'fingerprint': t.input_fingerprint, 'outputs': t.outputs} for k,t in self.graph.tasks.items()}}
        target = Path(path)
        temporary = target.with_suffix('.tmp')
        temporary.write_text(json.dumps(data, sort_keys=True))
        temporary.replace(target)

    def recover(self, path):
        data = json.loads(Path(path).read_text())
        if data['version'] != self.graph.version or set(data['tasks']) != set(self.graph.tasks):
            raise ValueError('checkpoint graph mismatch')
        self.state, self.state_version, self.spent, self.run_id = data['state'], data['state_version'], data['spent'], data['run_id']
        for k, saved in data['tasks'].items():
            t = self.graph.tasks[k]
            t.status = Status.PENDING if saved['status'] == 'RUNNING' else Status(saved['status'])
            t.input_fingerprint, t.outputs = saved['fingerprint'], saved['outputs']
        self.log = EventLog()
        for event in data['events']:
            self.log.append(event)
        self.emit('checkpoint_restored', state=self.state)
