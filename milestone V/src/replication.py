"""Ordered passive replication for two trusted processes on one Windows host.

The standby commits first. A lost ACK is an unknown result, resolved by reading
its sequence and snapshot before another command. The shared OS lock is only
writer fencing; order data is stored in two independent SQLite databases.
"""
import base64
import hashlib
import json
import os
import time
from pathlib import Path
import uuid
import zlib
from common import log, log_detail, rpc_once, crash_process
from storage import Store
MAX_STATE_BYTES = 4 * 1024 * 1024

def canonical(state):
    return json.dumps(state, sort_keys=True, separators=(',', ':'), allow_nan=False).encode('utf-8')

def digest(state):
    return hashlib.sha256(canonical(state)).hexdigest()

def pack_state(state):
    raw = canonical(state)
    if len(raw) > MAX_STATE_BYTES:
        raise ValueError('Demo snapshot exceeds 4 MiB; archive history before accepting more orders')
    packed = base64.b64encode(zlib.compress(raw)).decode('ascii')
    if len(packed) > 40000:
        raise ValueError('Compressed demo snapshot exceeds 40000 bytes')
    return packed

def unpack_state(payload):
    raw = base64.b64decode(payload, validate=True)
    decoder = zlib.decompressobj()
    text = decoder.decompress(raw, MAX_STATE_BYTES + 1)
    if len(text) > MAX_STATE_BYTES or not decoder.eof or decoder.unused_data:
        raise ValueError('Invalid or oversized replica snapshot')
    state = json.loads(text)
    if not isinstance(state, dict) or not all((k in state for k in ('orders', 'requests', 'boot_id', 'term', 'token', 'history'))):
        raise ValueError('Invalid state document')
    return state

class WriterGuard:

    def __init__(self, path):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.file = None
        self.token = None

    def acquire(self):
        if self.file:
            return
        self.path.touch(exist_ok=True)
        handle = open(self.path, 'r+b')
        handle.seek(0)
        try:
            if os.name == 'nt':
                import msvcrt
                msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl
                fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            handle.close()
            raise ValueError('Another local service still owns the writer lock; promotion refused')
        self.token = uuid.uuid4().hex
        handle.seek(1)
        handle.write(self.token.encode())
        handle.truncate()
        handle.flush()
        os.fsync(handle.fileno())
        self.file = handle

    def current_token(self):
        try:
            with open(self.path, 'rb') as f:
                f.seek(1)
                return f.read().decode('ascii')
        except OSError:
            return None

    def close(self):
        if not self.file:
            return
        self.file.seek(0)
        if os.name == 'nt':
            import msvcrt
            msvcrt.locking(self.file.fileno(), msvcrt.LK_UNLCK, 1)
        else:
            import fcntl
            fcntl.flock(self.file, fcntl.LOCK_UN)
        self.file.close()
        self.file = None

class ReplicaStore:

    def __init__(self, path, role, peer, authority):
        self.local = Store(path, reset=False)
        self.lock = self.local.lock
        self.guard = WriterGuard(authority)
        self.peer = peer
        self.closed = False
        self.degraded = False
        self.uncertain = False
        self.needs_boot = False
        self.peer_check_after = 0
        self.boot_target = None
        self.local.db.execute('CREATE TABLE IF NOT EXISTS replica_meta (id INTEGER PRIMARY KEY, sequence INTEGER, ready INTEGER)')
        row = self.local.db.execute('SELECT sequence,ready FROM replica_meta WHERE id=1').fetchone()
        self.sequence, self.ready = (row[0], bool(row[1])) if row else (0, False)
        self.role = 'backup'
        if role == 'primary':
            try:
                self.guard.acquire()
            except ValueError:
                pass  # main() reports the resolved role after initialization.
            else:
                self.role = 'primary'
                self.needs_boot = True

    def peer_call(self, message):
        reply = rpc_once(self.peer, message, timeout=3)
        if reply.get('status') == 'ERROR':
            raise ValueError(reply.get('message', 'Replica rejected operation'))
        return reply

    def read(self):
        return self.local.read()

    def _apply(self, state, sequence):
        with self.local.db:
            self.local.db.execute('INSERT OR REPLACE INTO state(id,body) VALUES(1,?)', (canonical(state).decode(),))
            self.local.db.execute('INSERT OR REPLACE INTO replica_meta(id,sequence,ready) VALUES(1,?,1)', (sequence,))
        self.sequence = sequence
        self.ready = True

    def _message(self, action, **fields):
        return {'action': action, 'writer_token': self.guard.token, **fields}

    def ensure_current(self):
        if self.role != 'primary':
            raise ConnectionError('Standby cannot execute user commands')
        if self.degraded and (not self.uncertain) and (time.monotonic() < self.peer_check_after):
            return
        try:
            other = self.peer_call({'action': 'REPL_STATUS'})
        except OSError:
            if self.degraded and (not self.uncertain):
                self.peer_check_after = time.monotonic() + 1
                return
            raise ConnectionError('Backup unavailable: mirrored service waits; outcome may be unknown, retry same request')
        if other.get('role') != 'backup':
            raise ValueError('Peer is not standby; refusing two writers')
        if other['sequence'] > self.sequence:
            if self.degraded:
                raise ValueError('Standby ahead of degraded writer; manual investigation required')
            snapshot = self.peer_call({'action': 'REPL_EXPORT'})
            self._apply(unpack_state(snapshot['payload']), snapshot['sequence'])
            log('RECONCILE: recovered the committed state from backup; no repeated checkout.')
            log_detail(f'RECONCILE sequence={self.sequence}')
        elif other['sequence'] == self.sequence and other['ready'] and self.ready and (other['digest'] != digest(self.read())):
            raise ValueError('Equal sequence has conflicting state; refusing overwrite')
        if not other['ready'] or other['sequence'] < self.sequence:
            self.peer_call(self._message('REPL_SYNC', sequence=self.sequence, payload=pack_state(self.read())))
            log('RESYNC: returning backup synchronized with the current state.')
            log_detail(f'RESYNC sequence={self.sequence}')
        if self.degraded:
            log('REDUNDANCY RESTORED: returning node caught up; mirrored writes resumed')
        self.degraded = False
        self.uncertain = False
        if self.needs_boot:
            state = self.read()
            if self.boot_target is None:
                self.boot_target = state['boot_id'] + 1
            if state['boot_id'] < self.boot_target:
                state.update(boot_id=self.boot_target, leader=None, holder=None, queue=[])
                self.save(state)
            self.needs_boot = False
            log_detail("SERVICE GENERATION: old Featured permission invalidated")
            log_detail(f"SERVICE GENERATION boot_id={state['boot_id']}")

    def save(self, state):
        if self.role != 'primary':
            raise ValueError('Standby cannot write application state')
        if self.uncertain:
            raise ConnectionError('Unknown replica outcome; reconcile before another write')
        if self.ready and digest(state) == digest(self.read()):
            return
        next_sequence = self.sequence + 1
        if not self.degraded:
            payload = pack_state(state)
            try:
                result = self.peer_call(self._message('REPL_COMMIT', sequence=next_sequence, payload=payload))
                if result.get('status') != 'ACK' or result.get('sequence') != next_sequence:
                    raise ConnectionError('Replica ACK did not match commit sequence')
            except (OSError, ValueError) as error:
                self.uncertain = True
                raise ConnectionError('Replica outcome uncertain; reconcile and retry same request: ' + str(error)) from error
        if getattr(self, 'crash_on_request', None) and self.crash_on_request == getattr(self, 'current_request', None):
            log('TEST FAILURE POINT: backup committed; primary has not applied or replied')
            crash_process()
        self._apply(state, next_sequence)
        log_detail(f"COMMIT sequence={self.sequence} mode={('SINGLE_COPY' if self.degraded else 'MIRRORED')}")

    def handle(self, message):
        with self.lock:
            action = message['action']
            if action == 'REPL_STATUS':
                return {'status': 'OK', 'role': self.role, 'sequence': self.sequence, 'ready': self.ready, 'digest': digest(self.read()), 'degraded': self.degraded, 'uncertain': self.uncertain}
            if action == 'REPL_EXPORT':
                return {'status': 'OK', 'sequence': self.sequence, 'payload': pack_state(self.read())}
            if self.role != 'backup':
                raise ValueError('Active writer rejects replica writes')
            if not message.get('writer_token') or message['writer_token'] != self.guard.current_token():
                raise ValueError('Stale local writer token')
            sequence = message.get('sequence')
            if type(sequence) is not int or sequence < 0:
                raise ValueError('Invalid replica sequence')
            state = unpack_state(message['payload'])
            if sequence < self.sequence:
                raise ValueError('Stale replica sequence')
            if sequence == self.sequence and self.ready:
                if digest(state) != digest(self.read()):
                    raise ValueError('Conflicting duplicate replica sequence')
                return {'status': 'ACK', 'sequence': sequence}
            if action == 'REPL_COMMIT' and sequence != self.sequence + 1:
                raise ValueError('Replica sequence gap; full resynchronization required')
            if action not in ('REPL_COMMIT', 'REPL_SYNC'):
                raise ValueError('Unknown replication operation')
            self._apply(state, sequence)
            if action == 'REPL_SYNC':
                log('REPLICA_SYNC: initial/recovery state saved to SQLite.')
                log_detail(f'REPLICA_SYNC sequence={sequence}; SQLite durable')
            else:
                log_detail(f"REPLICA_COMMIT sequence={sequence}; SQLite durable")
            return {'status': 'ACK', 'sequence': sequence}

    def promote(self):
        with self.lock:
            if self.role == 'primary':
                raise ValueError('This service is already primary')
            if not self.ready:
                raise ValueError('Standby has never synchronized; promotion refused')
            self.guard.acquire()
            self.role = 'primary'
            self.degraded = True
            self.uncertain = False
            self.needs_boot = False
            state = self.read()
            state.update(boot_id=state['boot_id'] + 1, leader=None, holder=None, queue=[])
            self.save(state)
            log('PROMOTED: this service is now primary. SINGLE_COPY until the other service rejoins.')
            log_detail(f"PROMOTED sequence={self.sequence} boot={state['boot_id']}")

    def close(self):
        if self.closed:
            return
        self.closed = True
        self.guard.close()
        self.local.close()
