"""Guided local restaurant registration and saved-restaurant selection."""
from contextlib import contextmanager
import json
from itertools import chain
import os
from pathlib import Path
import re
import socket
import tempfile
import time

from common import HOST, endpoint, log, peer_address, rpc

STARTUP_HELP = """RESTAURANT STARTUP HELP
  new       - register a new restaurant in this terminal
  1, 2, ... - choose a saved restaurant by its displayed number
  cancel    - exit registration without creating a file
  y / n     - confirm or discard registration
  Start Burger or another existing peer before registering a new restaurant.
  No browser, account or separate GUI window is needed."""


def saved_restaurants(data_dir):
    saved = []
    for path in sorted(Path(data_dir).glob('r*.json')):
        try:
            data = json.loads(path.read_text(encoding='utf-8-sig'))
            if (not re.fullmatch(r'r[0-9]+', data.get('restaurant_id', ''))
                    or not isinstance(data.get('name'), str) or not data['name'].strip()
                    or not isinstance(data.get('address'), str) or not isinstance(data.get('menu'), list)):
                continue
            port = data.get('peer_port', 7000 + int(data['restaurant_id'][1:]))
            if type(port) is not int or not 1 <= port <= 65535:
                continue
            saved.append((path, data))
        except (OSError, ValueError, TypeError, AttributeError):
            continue
    return sorted(saved, key=lambda row: (int(row[1]['restaurant_id'][1:]), str(row[0])))


def choose_restaurant(console, data_dir):
    saved = saved_restaurants(data_dir)
    lines = ['DIDI RESTAURANTS', 'Choose a saved restaurant or register a new one:']
    for index, (_, data) in enumerate(saved, 1):
        lines.append(f'  {index}. {data["name"]} ({data["restaurant_id"]})')
    register, leave = len(saved) + 1, len(saved) + 2
    lines.extend([f'  {register}. Register a new restaurant', f'  {leave}. Exit'])
    while True:
        text = console.read('\n'.join(lines) + f'\nChoose an option (1-{leave}):').strip().lower()
        if text in ('cancel', 'back'):
            return None
        if text == 'new':
            return 'new'
        if text.isascii() and text.isdecimal() and 1 <= int(text) <= leave:
            choice = int(text)
            if choice == leave:
                return None
            return 'new' if choice == register else saved[choice - 1][0]
        log(f'Please enter a number from 1 to {leave}, or type cancel to exit.')


class NoReachableRing(ValueError):
    """No saved peer answered discovery; explicit registration still refuses."""


def find_bootstrap(data_dir, preferred=None, exclude_id=None, include_defaults=True):
    candidates = [endpoint(preferred)] if preferred else []
    if preferred is None:
        for _, data in saved_restaurants(data_dir):
            if data.get('bootstrap'):
                try:
                    candidates.append(endpoint(data['bootstrap']))
                except (ValueError, AttributeError):
                    pass
            if data['restaurant_id'] != exclude_id:
                candidates.append((HOST, data.get('peer_port', 7000 + int(data['restaurant_id'][1:]))))
        if include_defaults:
            candidates.extend((HOST, port) for port in range(7001, 7006))
    seen = set()
    for address in candidates:
        if address in seen:
            continue
        seen.add(address)
        try:
            reply = rpc(address, {'action': 'TOPOLOGY'}, timeout=.6)
            members = reply.get('members')
            if reply.get('status') != 'OK' or not isinstance(members, list) or not members:
                continue
            for member in members:
                peer_address(member)
                if not re.fullmatch(r'r[0-9]+', member.get('restaurant_id', '')):
                    raise ValueError('Invalid peer ID')
        except (OSError, ValueError, KeyError, TypeError):
            continue
        if len(members) >= 16 and exclude_id is None:
            raise ValueError('The demo ring already has 16 restaurants. Leave a slot before registering.')
        return address, members
    raise NoReachableRing('No restaurant ring is reachable. Start an existing restaurant (for example Burger), then try again. No new registration was saved.')


def allocate_identity(data_dir, members):
    numbers = {1, 2, 3, 4, 5}
    used_ports = {7001, 7002, 7003, 7004, 7005}
    for path in Path(data_dir).glob('r*.json'):
        if re.fullmatch(r'r[0-9]+', path.stem):
            numbers.add(int(path.stem[1:]))
    for _, data in saved_restaurants(data_dir):
        numbers.add(int(data['restaurant_id'][1:]))
        used_ports.add(data.get('peer_port', 7000 + int(data['restaurant_id'][1:])))
    for member in members:
        numbers.add(int(member['restaurant_id'][1:]))
        used_ports.add(member['port'])
    number = max(numbers) + 1
    preferred = 7000 + number if 7000 + number <= 65535 else 7006
    for port in chain(range(preferred, 65536), range(7006, preferred)):
        if port in used_ports:
            continue
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
            try:
                probe.bind((HOST, port))
            except OSError:
                continue
        return f'r{number}', port
    raise ValueError('No local port is available for a new restaurant.')


@contextmanager
def registration_lock(data_dir):
    """One local registration allocator at a time; OS releases the lock on crash."""
    path = Path(data_dir) / '.registration.lock'
    with open(path, 'a+b') as guard:
        guard.seek(0, os.SEEK_END)
        if guard.tell() == 0:
            guard.write(b'0'); guard.flush()
        until = time.monotonic() + 5
        while True:
            try:
                guard.seek(0)
                if os.name == 'nt':
                    import msvcrt
                    msvcrt.locking(guard.fileno(), msvcrt.LK_NBLCK, 1)
                else:
                    import fcntl
                    fcntl.flock(guard, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except OSError:
                if time.monotonic() >= until:
                    raise ValueError('Another registration is in progress. Please try again shortly.')
                time.sleep(.05)
        try:
            yield
        finally:
            guard.seek(0)
            if os.name == 'nt':
                msvcrt.locking(guard.fileno(), msvcrt.LK_UNLCK, 1)
            else:
                fcntl.flock(guard, fcntl.LOCK_UN)



def restart_command(config_path, service=None, backup_service=None, peer_only=False):
    config_path = Path(config_path).resolve()
    command = 'python restaurant.py ' + config_path.stem
    if config_path.parent != (Path(__file__).resolve().parent / 'data').resolve():
        command += f' --data-dir "{config_path.parent}"'
    if service and service != '127.0.0.1:6000':
        command += f' --service {service}'
    if backup_service:
        command += f' --backup-service {backup_service}'
    if peer_only:
        command += ' --peer-only'
    return command


def register_restaurant(console, data_dir, bootstrap=None, service=None, backup_service=None, peer_only=False):
    data_dir = Path(data_dir)
    data_dir.mkdir(parents=True, exist_ok=True)
    def ask(prompt, limit):
        while True:
            text = console.read(prompt).strip()
            if text.lower() in ('cancel', 'back'):
                return None
            if not 1 <= len(text) <= limit:
                log(f'Please enter 1 to {limit} characters.')
                continue
            return text
    log('NEW RESTAURANT\n\n  Register once. Reopen this restaurant later.\n  Your details are saved after confirmation.\n\n  Type cancel to exit without registering.')
    name = ask('Step 1/3\n\n  What is the restaurant name?\n  Example: DiDi BBQ House', 100)
    if name is None:
        log('Registration cancelled. No file was created.'); return None
    while any(data['name'].strip().casefold() == name.casefold() for _, data in saved_restaurants(data_dir)):
        log('A saved restaurant already has that name. Choose it from startup or enter a different name.')
        name = ask('Step 1/3\n\n  Enter a different restaurant name:', 100)
        if name is None:
            return None
    address = ask('Step 2/3\n\n  What is the restaurant address?\n  Example: 600 BBQ Street', 200)
    if address is None:
        log('Registration cancelled. No file was created.'); return None
    seed, members = find_bootstrap(data_dir, bootstrap)
    rid, port = allocate_identity(data_dir, members)
    while True:
        choice = console.read(f'Step 3/3\n\n  Review your restaurant\n\n  Name: {name}\n  Address: {address}\n'
                              f'  Peer ID: {rid}\n  Port: {port}\n  Menu: add dishes after joining\n\nCreate and start? Type y or n:').strip().lower()
        if choice in ('n', 'cancel', 'back'):
            log('Registration cancelled. No file was created.'); return None
        if choice == 'y':
            break
        log('Please type y to register or n to cancel.')
    with registration_lock(data_dir):
        if any(data['name'].strip().casefold() == name.casefold() for _, data in saved_restaurants(data_dir)):
            raise ValueError('That restaurant name was just registered. Start again and choose the saved restaurant.')
        seed, members = find_bootstrap(data_dir, bootstrap)
        final_id, final_port = allocate_identity(data_dir, members)
        if (rid, port) != (final_id, final_port):
            log(f'Allocation updated while you confirmed: using {final_id} on port {final_port}.')
        path = data_dir / f'{final_id}.json'
        data = {'restaurant_id': final_id, 'name': name, 'address': address, 'menu': [],
                'peer_port': final_port, 'bootstrap': f'{seed[0]}:{seed[1]}'}
        temporary = None
        try:
            with tempfile.NamedTemporaryFile(mode='w', encoding='utf-8', dir=data_dir,
                                             prefix='.' + final_id + '.', suffix='.tmp', delete=False) as stream:
                temporary = Path(stream.name)
                json.dump(data, stream, indent=2, ensure_ascii=True)
                stream.write('\n');stream.flush();os.fsync(stream.fileno())
            if path.exists():
                raise FileExistsError('Configuration already exists; it was not overwritten.')
            os.replace(temporary, path)
        finally:
            if temporary is not None and temporary.exists():
                temporary.unlink()
    log(f'Registration saved: {name} ({final_id}).\n  Next time: {restart_command(path, service, backup_service, peer_only)}\nJoining the restaurant ring...')
    return path
