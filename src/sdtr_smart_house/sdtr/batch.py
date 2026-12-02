"""Sequential experiment repetitions for the SDTR Web Controller.

The Coordinator is reused unchanged. A repetition starts only after the
previous run reached COMPLETED (including its drain period), then a 5 s pause.
"""
from __future__ import annotations

import copy
import sqlite3
import threading
import time
from datetime import datetime, timezone


class BatchRunner:
    def __init__(self, coordinator, db_path: str, pause_seconds: int = 5):
        self.coordinator = coordinator
        self.db_path = db_path
        self.pause_seconds = pause_seconds
        self.lock = threading.RLock()
        self.thread = None
        self.cancel = threading.Event()
        self.status = {
            'state': 'IDLE', 'base_id': None, 'repetitions': 0,
            'completed': 0, 'current_id': None, 'runs': [],
            'pause_seconds': pause_seconds, 'error': None,
        }

    def _ids(self, base_id, repetitions):
        return [f'{base_id}-REP{i:02d}' for i in range(1, repetitions + 1)]

    def _preflight(self, ids):
        with sqlite3.connect(self.db_path, timeout=30) as db:
            for experiment_id in ids:
                for table in ('metrics', 'producer_summaries'):
                    if db.execute(f'SELECT 1 FROM {table} WHERE experiment_id=? LIMIT 1', (experiment_id,)).fetchone():
                        raise ValueError(f'Experiment ID already has persisted data: {experiment_id}')

    def start(self, experiment, repetitions):
        if isinstance(repetitions, bool) or not isinstance(repetitions, int) or not 1 <= repetitions <= 50:
            raise ValueError('Repetitions must be an integer between 1 and 50')
        base_id = experiment['experiment_id'].strip()
        if not base_id or base_id.endswith('-REP'):
            raise ValueError('Use a base ID without the -REP suffix')
        if len(base_id) > 80:
            raise ValueError('Experiment base ID is too long')
        ids = self._ids(base_id, repetitions)
        with self.lock:
            if self.thread and self.thread.is_alive():
                raise RuntimeError('A batch is already running')
            self._preflight(ids)
            self.cancel.clear()
            self.status = dict(state='PREPARING', base_id=base_id, repetitions=repetitions,
                               completed=0, current_id=None, runs=[], pause_seconds=self.pause_seconds, error=None)
            self.thread = threading.Thread(target=self._run, args=(copy.deepcopy(experiment), ids), daemon=True,
                                           name='sdtr-batch-runner')
            self.thread.start()
        return dict(self.status)

    def _run(self, base, ids):
        try:
            for index, experiment_id in enumerate(ids):
                if self.cancel.is_set():
                    self.status['state'] = 'ABORTED'
                    return
                experiment = copy.deepcopy(base)
                experiment['experiment_id'] = experiment_id
                self.status['current_id'] = experiment_id
                self.status['state'] = 'RUNNING'
                started_at = datetime.now(timezone.utc).isoformat()
                # Coordinator.run is synchronous and returns only after its drain and summaries.
                self.coordinator.run(experiment)
                result = self.coordinator.state
                self.status['runs'].append(dict(experiment_id=experiment_id, state=result,
                                                started_at_utc=started_at,
                                                finished_at_utc=datetime.now(timezone.utc).isoformat()))
                if result != 'COMPLETED':
                    self.status['state'] = 'FAILED'
                    self.status['error'] = f'{experiment_id} ended with {result}; remaining repetitions not started'
                    return
                self.status['completed'] += 1
                if index < len(ids) - 1:
                    self.status['state'] = 'PAUSED'
                    if self.cancel.wait(self.pause_seconds):
                        self.status['state'] = 'ABORTED'
                        return
            self.status['state'] = 'COMPLETED'
            self.status['current_id'] = None
        except Exception as error:
            self.status['state'] = 'FAILED'
            self.status['error'] = f'{type(error).__name__}: {error}'

    def abort(self):
        self.cancel.set()
        if self.status['state'] in ('RUNNING', 'PREPARING'):
            self.coordinator.abort()
        elif self.status['state'] == 'PAUSED':
            self.status['state'] = 'ABORTED'

    def snapshot(self):
        with self.lock:
            return copy.deepcopy(self.status)
