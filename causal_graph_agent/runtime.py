from __future__ import annotations
import asyncio
import copy
import hashlib
import json
import math
import os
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
    return hashlib.sha256(json.dumps({k: [k in state, state.get(k)] for k in sorted(keys)}, sort_keys=True).encode()).hexdigest()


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
    action_version: str = 'v1'
    read_versions: dict = field(default_factory=dict)
    output_versions: dict = field(default_factory=dict)
    execution_key: str | None = None
    attempts: int = 0
    request_fingerprint: str | None = None


class EventLog:
    """One SQLite transaction persists an event and the resulting runtime image."""
    def __init__(self, path=':memory:', observer=None):
        self.observer=observer
        self.observer_errors=[]
        self.db = sqlite3.connect(path)
        self.db.execute('PRAGMA journal_mode=WAL')
        self.db.execute('PRAGMA synchronous=FULL')
        self.db.execute('CREATE TABLE IF NOT EXISTS events (seq INTEGER PRIMARY KEY AUTOINCREMENT, id TEXT UNIQUE, body TEXT)')
        self.db.execute('CREATE TABLE IF NOT EXISTS snapshots (run_id TEXT PRIMARY KEY, body TEXT)')

    def append(self, event, event_id=None, snapshot=None):
        with self.db:
            inserted = self.db.execute('INSERT OR IGNORE INTO events(id,body) VALUES (?,?)',
                (event_id or str(uuid.uuid4()), json.dumps(event, sort_keys=True))).rowcount
            if inserted and snapshot is not None:
                self.db.execute('INSERT OR REPLACE INTO snapshots VALUES (?,?)',
                                (snapshot['run_id'], json.dumps(snapshot, sort_keys=True)))

        if self.observer:
            try: self.observer.record(event)
            except Exception as exc: self.observer_errors.append(str(exc))

    def replay(self, run_id=None):
        events = [json.loads(row[0]) for row in self.db.execute('SELECT body FROM events ORDER BY seq')]
        return events if run_id is None else [e for e in events if e.get('run_id') == run_id]

    def snapshot(self, run_id):
        row = self.db.execute('SELECT body FROM snapshots WHERE run_id=?', (run_id,)).fetchone()
        if row is None:
            raise ValueError('unknown durable run')
        return json.loads(row[0])

    def close(self):
        self.db.close()


class Graph:
    def __init__(self, tasks, version=1):
        self.tasks = {t.id: t for t in tasks}
        if any(not math.isfinite(t.cost) or not math.isfinite(t.timeout) or t.cost < 0 or t.timeout <= 0 or not isinstance(t.retries, int) or t.retries < 0 for t in tasks):
            raise ValueError('invalid task resource configuration')
        if len(self.tasks) != len(tasks):
            raise ValueError('duplicate task ID')
        self.version = version
        self.validate()

    def validate(self):
        if any(not math.isfinite(t.cost) or not math.isfinite(t.timeout) or t.cost < 0 or t.timeout <= 0
               or not isinstance(t.retries, int) or t.retries < 0 for t in self.tasks.values()):
            raise ValueError('invalid task resource configuration')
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
            audit.append({'operation': op, 'task_id': key, 'value': value if isinstance(value, str) else None})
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
            candidate.tasks[key].execution_key = None
            candidate.tasks[key].attempts = 0
        candidate.version += 1
        log.append({'type': 'graph_patch', 'graph_version': candidate.version, 'operations': audit, 'invalidated': sorted(changed)})
        self.tasks, self.version = candidate.tasks, candidate.version
        return changed


class Runtime:
    def __init__(self, graph, state=None, log=None, budget=100):
        if not math.isfinite(budget) or budget < 0:
            raise ValueError('invalid budget')
        self.graph, self.state = graph, copy.deepcopy(state or {})
        self.log = log or EventLog()
        self.budget, self.spent, self.state_version = budget, 0, 0
        self.key_versions = {k: 0 for k in self.state}
        self.run_id = str(uuid.uuid4())
        self._running, self._workers = False, {}
        self.emit('run_started', state=self.state)

    def signature(self):
        return {k: {'dependencies': sorted(t.dependencies), 'reads': sorted(t.reads),
            'writes': sorted(t.writes), 'action_version': t.action_version,
            'retries': t.retries, 'timeout': t.timeout, 'cost': t.cost,
            'reusable': t.reusable, 'external': getattr(t.action, 'contract_version', None)}
            for k,t in self.graph.tasks.items()}

    def image(self):
        return {'schema': 2, 'state': copy.deepcopy(self.state), 'version': self.graph.version,
            'signature': self.signature(), 'state_version': self.state_version,
            'key_versions': dict(self.key_versions), 'spent': self.spent, 'budget': self.budget,
            'run_id': self.run_id, 'tasks': {k: {'status': t.status.value,
                'fingerprint': t.input_fingerprint, 'outputs': t.outputs,
                'read_versions': t.read_versions, 'output_versions': t.output_versions,
                'state_version': t.state_version, 'execution_key': t.execution_key,
                'attempts': t.attempts, 'request_fingerprint': t.request_fingerprint} for k,t in self.graph.tasks.items()}}

    def emit(self, kind, **data):
        self.log.append({'type': kind, 'run_id': self.run_id, 'graph_version': self.graph.version,
            'state_version': self.state_version, **copy.deepcopy(data)}, snapshot=self.image())

    def invalid(self):
        return self.graph.closure({t.id for t in self.graph.tasks.values()
            if t.status == Status.INVALIDATED or (t.status == Status.SUCCEEDED and (not t.reusable or
                t.input_fingerprint != fingerprint(self.state, t.reads) or
                any(self.key_versions.get(k, -1) != v for k,v in t.read_versions.items()) or
                any(self.key_versions.get(k, -1) != v for k,v in t.output_versions.items())))})

    def update_state(self, changes):
        """The supported mutation API, including while workers are running."""
        self.state_version += 1
        for key, value in copy.deepcopy(changes).items():
            self.state[key] = value
            self.key_versions[key] = self.key_versions.get(key, -1) + 1
        self._invalidate(self.invalid())
        self.emit('state_updated', changes=changes, invalidated=sorted(self.invalid()))

    def _invalidate(self, keys):
        for key in keys:
            task = self.graph.tasks[key]
            task.status, task.execution_key, task.attempts = Status.INVALIDATED, None, 0

    def patch(self, base_version, operations):
        """Apply a graph patch and its runtime image in one durable transaction.

        Resume requires supplying task definitions for the resulting signature.
        Code/callables are intentionally never deserialized from the database.
        """
        original = copy.deepcopy(self.graph)
        candidate = copy.deepcopy(self.graph)
        buffered = EventLog()
        try:
            affected = candidate.patch(base_version, operations, buffered)
            audit = buffered.replay()[-1]
        finally:
            buffered.close()
        self.graph.tasks, self.graph.version = candidate.tasks, candidate.version
        try:
            self.emit('graph_patch', operations=audit['operations'], invalidated=sorted(affected))
        except Exception:
            self.graph.tasks, self.graph.version = original.tasks, original.version
            raise
        return affected

    def cancel(self, task_id=None):
        keys = set(self.graph.tasks) if task_id is None else self.graph.closure({task_id})
        if not keys <= self.graph.tasks.keys():
            raise ValueError('unknown task')
        for key in keys:
            task = self.graph.tasks[key]
            if task.status != Status.SUCCEEDED:
                task.status = Status.CANCELLED
            if key in self._workers:
                self._workers[key].cancel()
        self.emit('tasks_cancelled', task_ids=sorted(keys))

    async def _execute(self, task, version):
        snapshot = copy.deepcopy(self.state)
        versions = {k: self.key_versions.get(k, -1) for k in task.reads | task.writes}
        # Retries and recovered attempts share one provider idempotency key.
        request_fingerprint = fingerprint(snapshot, task.reads)
        if task.request_fingerprint != request_fingerprint:
            task.execution_key, task.attempts = None, 0
        task.request_fingerprint = request_fingerprint
        task.execution_key = task.execution_key or str(uuid.uuid4())
        error = 'attempts exhausted'
        while task.attempts <= task.retries:
            if task.status == Status.CANCELLED:
                return None
            if self.spent + task.cost > self.budget:
                error = 'resource budget exhausted'
                break
            self.spent += task.cost
            task.attempts += 1
            self.emit('task_started', task_id=task.id, action_id=task.execution_key,
                attempt=task.attempts, inputs=snapshot)
            try:
                if not task.precondition(snapshot):
                    raise ValueError('precondition failed')
                if hasattr(task.action, 'invoke'):
                    call = task.action.invoke({k:copy.deepcopy(snapshot[k]) for k in task.reads if k in snapshot}, task.execution_key)
                else:
                    call = task.action(copy.deepcopy(snapshot))
                output = await asyncio.wait_for(call, task.timeout)
                if not isinstance(output, dict) or not set(output) <= task.writes:
                    raise ValueError('undeclared write or invalid output')
                json.dumps(output, allow_nan=False)
                if not task.success({**snapshot, **output}):
                    raise ValueError('success criterion failed')
                return task, versions, output, None, version
            except asyncio.CancelledError:
                return None
            except Exception as exc:
                error = str(exc)
                self.emit('attempt_failed', task_id=task.id, error=error)
        return task, versions, None, error, version

    async def run(self):
        if self._running:
            raise RuntimeError('run already active')
        self._running = True
        try:
            self._invalidate(self.invalid())
            while True:
                ready = []
                for t in self.graph.tasks.values():
                    if t.status not in {Status.PENDING, Status.INVALIDATED, Status.READY, Status.BLOCKED}:
                        continue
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
                self._workers = {t.id: asyncio.create_task(self._execute(t, version)) for t in ready}
                results = await asyncio.gather(*self._workers.values())
                self._workers = {}
                for result in results:
                    if result is None:
                        continue
                    task, versions, output, error, expected = result
                    current = self.graph.tasks.get(task.id)
                    if current is not None and current.status == Status.CANCELLED:
                        continue
                    if self.graph.version != expected or current is None or current.status != Status.RUNNING or any(self.key_versions.get(k,-1) != v for k,v in versions.items()):
                        if current is not None:
                            self._invalidate({task.id})
                        self.emit('stale_result_rejected', task_id=task.id)
                        continue
                    task.status = Status.FAILED if error else Status.SUCCEEDED
                    if not error:
                        # Versions include self-writes, avoiding perpetual invalidation
                        # of tasks which read and update the same key.
                        self.state_version += 1
                        for key, value in copy.deepcopy(output).items():
                            self.state[key] = value
                            self.key_versions[key] = self.key_versions.get(key, -1) + 1
                        task.input_fingerprint = fingerprint(self.state, task.reads)
                        task.outputs = copy.deepcopy(output)
                        task.read_versions = {k:self.key_versions.get(k,-1) for k in task.reads}
                        task.output_versions = {k:self.key_versions[k] for k in output}
                        task.state_version = self.state_version
                    self.emit('task_finished', task_id=task.id, status=task.status.value, outputs=output, error=error)
            self.emit('run_finished', statuses={k:t.status.value for k,t in self.graph.tasks.items()})
            return all(t.status == Status.SUCCEEDED for t in self.graph.tasks.values())
        except asyncio.CancelledError:
            self.cancel()
            await asyncio.gather(*self._workers.values(), return_exceptions=True)
            raise
        except Exception:
            for worker in self._workers.values():
                worker.cancel()
            await asyncio.gather(*self._workers.values(), return_exceptions=True)
            raise
        finally:
            self._running, self._workers = False, {}

    def checkpoint(self, path):
        data = {**self.image(), 'events': self.log.replay(self.run_id)}
        target = Path(path)
        temporary = target.with_name(target.name + '.' + str(uuid.uuid4()) + '.tmp')
        with temporary.open('w') as handle:
            json.dump(data, handle, sort_keys=True, allow_nan=False)
            handle.flush()
            os.fsync(handle.fileno())
        temporary.replace(target)
        directory = os.open(str(target.parent), os.O_RDONLY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)

    def _restore(self, data):
        if data.get('schema') != 2 or data['version'] != self.graph.version or data['signature'] != self.signature():
            raise ValueError('checkpoint graph/configuration mismatch')
        self.state, self.state_version = data['state'], data['state_version']
        self.key_versions = data['key_versions']
        self.spent, self.budget, self.run_id = data['spent'], data['budget'], data['run_id']
        for key, saved in data['tasks'].items():
            task = self.graph.tasks[key]
            task.status = Status(saved['status'])
            task.input_fingerprint, task.outputs = saved['fingerprint'], saved['outputs']
            for attr in ('read_versions', 'output_versions', 'execution_key', 'attempts', 'state_version', 'request_fingerprint'):
                setattr(task, attr, saved[attr])
            if task.status == Status.RUNNING:
                task.status = Status.PENDING
                # An interrupted attempt resumes with the same key and incurs a
                # new call cost. It does not consume an additional retry slot.
                task.attempts = max(0, task.attempts - 1)

    @classmethod
    def resume(cls, graph, log, run_id):
        data = log.snapshot(run_id)
        runtime = cls.__new__(cls)
        runtime.graph, runtime.log = graph, log
        runtime._running, runtime._workers = False, {}
        runtime._restore(data)
        runtime.emit('checkpoint_restored', state=runtime.state)
        return runtime

    def recover(self, path):
        if self._running:
            raise RuntimeError('cannot recover an active run')
        data = json.loads(Path(path).read_text())
        self._restore(data)
        self.log = EventLog()
        for event in data['events']:
            self.log.append(event)
        self.emit('checkpoint_restored', state=self.state)
