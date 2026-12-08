"""Restaurant cooking client AND ring peer. No separate peer process is needed."""
import argparse
import json
from pathlib import Path
import threading
import time
import re
import os
from coordination import Coordinator
from menu_editor import manage_menu
from restaurant_setup import STARTUP_HELP, NoReachableRing, choose_restaurant, find_bootstrap, register_restaurant, registration_lock, restart_command

from common import (HOST, Console, Subscription, configure, endpoint, envelope, log, log_detail,
                    short_restaurant_name, peer_address, response, rpc, reliable_rpc, fetch_orders, send_message, start_server, PROCESS_SESSION, crash_process, OrderTracker, TERMINAL_ORDER_STATES, SUPPORT_MESSAGE)


RESTAURANTS = {
    'burger': ('r1.json', 7001),
    'pizza': ('r2.json', 7002),
    'sushi': ('r3.json', 7003),
    'chicken': ('r4.json', 7004),
    'noodle': ('r5.json', 7005),
}


def load_restaurant(path):
    data = json.loads(Path(path).read_text(encoding='utf-8-sig'))
    for field in ('restaurant_id', 'name', 'address'):
        if not isinstance(data.get(field), str) or not data[field].strip():
            raise ValueError(f'{field} must be a non-empty string')
    if not re.fullmatch(r'r[0-9]+', data['restaurant_id']):
        raise ValueError('restaurant_id must have the form r1, r2, ...')
    if not isinstance(data.get('menu'), list):
        raise ValueError('Menu must be a list')
    seen = set()
    for item in data['menu']:
        if not isinstance(item, dict) or not isinstance(item.get('item_id'), str) or not item['item_id']:
            raise ValueError('Every menu item needs an item_id')
        if item['item_id'] in seen:
            raise ValueError('Menu item IDs must be unique')
        seen.add(item['item_id'])
        if not isinstance(item.get('name'), str) or not item['name'].strip():
            raise ValueError('Every menu item needs a name')
        if type(item.get('price_cents')) is not int or not 0 < item['price_cents'] <= 100000:
            raise ValueError('Price must be integer cents between 1 and 100000')
        if type(item.get('available')) is not bool:
            raise ValueError('available must be true or false')
    retired = data.get('retired_item_ids', [])
    if (not isinstance(retired, list) or not all(isinstance(item, str) and item for item in retired)
            or len(set(retired)) != len(retired) or seen.intersection(retired)):
        raise ValueError('Retired item IDs must be unique strings and cannot be active menu items')
    return data


class RestaurantPeer:
    def __init__(self, resource, port):
        self.resource = resource
        self.me = {'restaurant_id': resource['restaurant_id'], 'name': resource['name'],
                   'host': HOST, 'port': port, 'session': PROCESS_SESSION}
        self.coordinator = None
        self.members = [self.me]
        self.lock = threading.Lock()
        self.stopped = threading.Event()

    def snapshot(self):
        with self.lock:
            return [dict(member) for member in self.members]

    def set_members(self, members):
        if not isinstance(members, list) or not 1 <= len(members) <= 16:
            raise ValueError('Ring must contain 1 to 16 members')
        ids, addresses = set(), set()
        for member in members:
            address = peer_address(member)
            rid = member.get('restaurant_id')
            if not isinstance(rid, str) or not rid or rid in ids or address in addresses:
                raise ValueError('Peer IDs and addresses must be unique')
            ids.add(rid)
            addresses.add(address)
        if self.me not in members:
            raise ValueError('Membership snapshot must contain this peer')
        ordered = sorted(members, key=lambda m: m['restaurant_id'])
        with self.lock:
            changed = self.members != ordered
            self.members = ordered
        if changed:
            log('Ring membership: ' + ' -> '.join(m['restaurant_id'] for m in ordered))

    def distribute(self, members):

        failed = []
        for member in members:
            try:
                reply = rpc(peer_address(member), {'action': 'SET_MEMBERS', 'members': members}, timeout=2)
                if reply.get('status') != 'OK':
                    failed.append(member['restaurant_id'])
            except (OSError, ValueError):
                failed.append(member['restaurant_id'])
        return failed

    def join(self, bootstrap):
        reply = rpc(bootstrap, {'action': 'TOPOLOGY'})
        if reply.get('status') != 'OK':
            raise ValueError('Bootstrap did not return a topology')
        members = reply['members']
        for member in members:
            if member['restaurant_id'] != self.me['restaurant_id'] and peer_address(member) != peer_address(self.me):
                continue

            try:
                proof = rpc(peer_address(member), {'action': 'PING'}, timeout=0.8)
            except OSError:
                proof = {}
            if proof.get('session') not in (None, self.me['session']):
                raise ValueError('Peer ID or endpoint belongs to another live process')
            if member['restaurant_id'] != self.me['restaurant_id']:
                raise ValueError('Endpoint belongs to a different peer ID')
        members = [m for m in members if m['restaurant_id'] != self.me['restaurant_id']]
        members = members + [self.me]
        self.set_members(members)
        failed = self.distribute(self.snapshot())
        if failed:
            # Best effort rollback: report failed update, do not claim atomic membership.
            self.distribute(reply['members'])
            raise ConnectionError(f'Join incomplete at {failed}; restart ring to restore consistent membership')
        log(f'JOIN completed for {self.me["restaurant_id"]}')

    def leave(self, request):
        members = [m for m in self.snapshot() if m != self.me]
        failed = self.distribute(members) if members else []
        if failed:
            return response(request, 'ERROR', message=f'Leave incomplete at {failed}; ring membership may be out of date')
        self.stopped.set()
        log('Left the ring successfully.')
        return response(request, 'LEFT')

    def lookup(self, request):
        rid = request.get('restaurant_id')
        if not isinstance(rid, str) or not rid.strip():
            raise ValueError('restaurant_id must be a non-empty string')
        path = request.get('path', [])
        hops = request.get('hops_left', 16)
        unreachable = request.get('unreachable', [])
        if (not isinstance(path, list) or not all(isinstance(p, str) for p in path)
                or not isinstance(unreachable, list) or not all(isinstance(p, str) for p in unreachable)
                or type(hops) is not int or not 0 <= hops <= 16):
            raise ValueError('Invalid lookup path or hop budget')
        if self.me['restaurant_id'] in path:
            return response(request, 'NOT_FOUND', path=path, unreachable=unreachable)
        if hops == 0:
            return response(request, 'HOP_LIMIT', path=path, unreachable=unreachable)
        path = path + [self.me['restaurant_id']]
        log(f'LOOKUP {rid} request={request.get("request_id")} path={" -> ".join(path)}')
        if rid == self.me['restaurant_id']:
            with self.lock:
                resource = self.resource
            return response(request, 'FOUND', resource=resource, peer=self.me,
                            path=path, unreachable=unreachable)
        if hops == 1:
            return response(request, 'HOP_LIMIT', path=path, unreachable=unreachable)
        members = self.snapshot()
        position = members.index(self.me)

        candidates = members[position + 1:] + members[:position]
        for member in candidates:
            target = member['restaurant_id']
            if target in path or target in unreachable:
                continue
            forwarded = envelope({'action': 'LOOKUP', 'restaurant_id': rid,
                                  'request_id': request.get('request_id'), 'path': path,
                                  'hops_left': hops - 1, 'unreachable': unreachable})
            try:
                reply = rpc(peer_address(member), forwarded, timeout=10)

                reply.pop('message_id', None)
                reply.pop('sender_id', None)
                reply.pop('timestamp', None)
                return envelope(reply)
            except (OSError, ValueError) as error:
                log(f'Peer {target} unreachable; trying next known successor: {error}')
                unreachable = unreachable + [target]
        return response(request, 'NOT_FOUND', path=path, unreachable=unreachable)

    def handle_connection(self, conn, stream, request):
        action = request.get('action')
        if action == 'PING':
            reply = response(request, 'OK', restaurant_id=self.me['restaurant_id'], session=self.me['session'])
        elif self.coordinator and action in ('ELECTION', 'COORDINATOR', 'FEATURE_REQUEST', 'FEATURE_STOP',
                                             'COORD_STATUS', 'LOCK_REQUEST', 'LOCK_RENEW', 'LOCK_RELEASE'):
            reply = response(request, **self.coordinator.handle(request))
        elif action == 'TOPOLOGY':
            reply = response(request, 'OK', members=self.snapshot())
        elif action == 'SET_MEMBERS':
            self.set_members(request.get('members'))
            reply = response(request, 'OK')
        elif action == 'LOOKUP':
            reply = self.lookup(request)
        elif action == 'LEAVE':
            reply = self.leave(request)
        else:
            reply = response(request, 'ERROR', message='Unknown peer action')
        send_message(conn, reply)


def restaurant_help(resource, peer_only=False):
    lines = [f'RESTAURANT HELP | {resource["name"]} ({resource["restaurant_id"]})']
    if not peer_only:
        lines.extend([
            '  Enter           - confirm cooking or pickup handoff when prompted',
            '  ready ORDER_ID  - mark a selected order cooked',
            '  pickup ORDER_ID - confirm handoff after driver pickup confirmation',
            '  issue [ORDER_ID] - report a problem and cancel an unfinished order',
            '  leader          - show the restaurant coordinator and your Featured grant',
            '  feature         - request the shared Featured slot',
            '  release         - release Featured or cancel your queued request'])
    lines.extend(['  menu            - guided menu editor: dishes, prices, availability and remaining stock',
                  '  topology        - show restaurant ring membership',
                  '  leave           - leave the ring gracefully and close',
                  '  crash           - simulate an abrupt restaurant failure',
                  '  help            - show this help without confirming an order',
                  '  Ctrl+C          - request graceful leave and stop'])
    return '\n'.join(lines)



def restaurant_log_label(resource):
    return resource['restaurant_id'] + '-' + short_restaurant_name(resource['name'])


def main():
    parser = argparse.ArgumentParser(description='Restaurant app and P2P ring node')
    parser.add_argument('name', nargs='?', type=str.lower,
                        help='Burger, Pizza, Sushi, Chicken, Noodle, new, or a saved peer ID (r6)')
    parser.add_argument('--data-dir', help='Saved restaurant catalog directory (advanced)')
    parser.add_argument('--config', help='Custom menu JSON file (advanced)')
    parser.add_argument('--port', type=int, help='Override the default port (advanced)')
    parser.add_argument('--join', help='Existing peer, for example 127.0.0.1:7001')
    parser.add_argument('--service', default='127.0.0.1:6000')
    parser.add_argument('--peer-only', action='store_true', help='Run overlay without order service')
    parser.add_argument('--auto-ready', action='store_true', help='Noninteractive cooking for tests')
    parser.add_argument('--details', action='store_true')
    parser.add_argument('--backup-service', help='Optional alternate service endpoint for custom-port demos')
    args = parser.parse_args()
    from common import configure_service_pair
    configure_service_pair(endpoint(args.service), endpoint(args.backup_service) if args.backup_service else None)
    data_dir = Path(args.data_dir) if args.data_dir else Path(__file__).resolve().parent / 'data'
    configure('RESTAURANT', args.details)
    console = Console(help_text=STARTUP_HELP)
    server = subscription = None
    peer = None
    created = False
    service_failed = threading.Event()
    if not args.peer_only:
        service_failed.set()
    tracker = OrderTracker()
    try:
        selected = None
        if args.name and args.config:
            parser.error('Choose a restaurant name OR --config, not both')
        if args.name == 'new':
            selected = 'new'
        elif args.name in RESTAURANTS:
            filename, default_port = RESTAURANTS[args.name]
            args.config = data_dir / filename
            if args.port is None:
                args.port = default_port
        elif args.name:
            if re.fullmatch(r'r[0-9]+', args.name) and (data_dir / f'{args.name}.json').is_file():
                selected = data_dir / f'{args.name}.json'
            else:
                parser.error('Choose Burger, Pizza, Sushi, Chicken, Noodle, new, or a saved peer ID such as r6')
        elif not args.config:
            selected = choose_restaurant(console, data_dir)
            if selected is None:
                return 0
        if selected == 'new':
            if args.port is not None:
                parser.error('new chooses a free port automatically; use --port with a saved restaurant instead')
            selected = register_restaurant(console, data_dir, args.join, args.service, args.backup_service, args.peer_only)
            if selected is None:
                return 0
            created = True
        if selected is not None:
            args.config = selected
        if not args.config:
            parser.error('Choose a restaurant or use --config')
        resource = load_restaurant(args.config)
        if args.port is None:
            args.port = resource.get('peer_port')
            if args.port is None and selected is not None:
                args.port = 7000 + int(resource['restaurant_id'][1:])
        if args.port is None:
            parser.error('Custom --config requires --port (or peer_port in the JSON file)')
        if selected is not None:
            try:
                proof = rpc((HOST, args.port), {'action': 'PING'}, timeout=.5)
            except OSError:
                proof = {}
            if proof.get('restaurant_id') == resource['restaurant_id']:
                raise ValueError('This restaurant is already running. Use its existing terminal.')
        configure(resource['restaurant_id'], args.details,
                  log_label=lambda: restaurant_log_label(resource))
        peer = RestaurantPeer(resource, args.port)
        managed_start = selected is not None or args.name in RESTAURANTS
        if managed_start:
            # Discovery and binding share the existing local catalog lock, so
            # simultaneous starts cannot both decide to create the first ring.
            with registration_lock(data_dir):
                seed = endpoint(args.join) if args.join else None
                if seed is None:
                    try:
                        seed, _ = find_bootstrap(data_dir, exclude_id=resource['restaurant_id'],
                                                 include_defaults=False)
                    except NoReachableRing:
                        pass
                server = start_server(peer, args.port)
                if seed:
                    peer.join(seed)
                else:
                    log('Created a new ring. Waiting for other restaurants.')
        else:
            server = start_server(peer, args.port)
            if args.join:
                peer.join(endpoint(args.join))
        service_address = endpoint(args.service)

        def observe(order):
            if not isinstance(order, dict) or order.get('restaurant_id') != resource['restaurant_id']:
                return
            previous = tracker.get(order['order_id'])
            if not tracker.update(order):
                return
            if previous is None and order['status'] == 'ACCEPTED':
                log(f'New order {order["order_id"]}: {order["items"]}; total={order["total_cents"]} cents')
            else:
                log(f'Order {order["order_id"]}: {order["status"]}')
            if order['status'] == 'CANCELLED':
                log(SUPPORT_MESSAGE)

        def on_event(event):
            observe(event.get('payload'))

        def on_disconnect(error):
            service_failed.set()
            log(f'Order service disconnected: {error}. Waiting to reconnect; orders are not cancelled.')

        sync_lock = threading.Lock()
        waiting_notice = False

        def resynchronize(announce=True):
            nonlocal waiting_notice
            with sync_lock:
                try:
                    orders = fetch_orders(service_address, restaurant_id=resource['restaurant_id'])
                except (OSError, ValueError) as error:
                    service_failed.set()
                    if announce and not waiting_notice:
                        log('Connected to order service. Waiting for service readiness.')
                        waiting_notice = True
                    log_detail(f'State refresh deferred: {error}')
                    return False
                for order in orders:
                    observe(order)
                service_failed.clear()
                if waiting_notice:
                    log('Order service ready.')
                elif announce:
                    log('Connected to order service.')
                waiting_notice = False
                if announce:
                    log_detail('Restaurant state resynchronized from durable orders')
                return True

        if not args.peer_only:
            peer.coordinator = Coordinator(peer, service_address)
            peer.coordinator.start()
            subscription = Subscription(service_address, resource['restaurant_id'], on_event, on_disconnect,
                                        on_connect=resynchronize, display_name=resource['name'])
            subscription.start()
        log_detail(f'Restaurant peer ready at {HOST}:{args.port}; PID={os.getpid()}')
        if args.peer_only:
            log('Restaurant ready for P2P lookup.')
        log('Type help for commands. Enter confirms cooking/pickup only when prompted.')
        console.help_text = lambda: restaurant_help(resource, args.peer_only)
        if created:
            resource = manage_menu(console, peer, args.config, None if args.peer_only else service_address, first_setup=True)
            if not resource['menu']:
                log('Setup complete. No dishes yet; type menu when you are ready to add them.')
            elif args.peer_only:
                log('Setup complete. Restaurant ready for P2P lookup.')
            elif service_failed.is_set() or not subscription.ready.is_set():
                log('Setup complete. Waiting for connection to order service.')
            else:
                log('Setup complete. Waiting for orders.')
        elif not resource['menu']:
            log('No dishes yet. Type menu and choose 2 to add your first dish.')
        next_snapshot = 0
        shown = set()
        while not peer.stopped.is_set():
            if not args.peer_only and time.monotonic() >= next_snapshot:
                next_snapshot = time.monotonic() + 2
                try:
                    resynchronize(announce=False)
                except (OSError, ValueError):
                    service_failed.set()
            active = [o for o in tracker.all() if o['status'] not in TERMINAL_ORDER_STATES]
            actionable = [o for o in active if o['status'] in ('ACCEPTED', 'WAITING_PICKUP_CONFIRMATION')]
            for order in actionable:
                key = (order['order_id'], order['status'])
                if key not in shown:
                    if order['status'] == 'ACCEPTED':
                        log(f'Order {order["order_id"]}: Press Enter when cooking is finished, or type issue.')
                    else:
                        log(f'Order {order["order_id"]}: Confirm pickup handoff to {order["assigned_driver"]} with Enter, or type issue.')
                    shown.add(key)
            command = '' if args.auto_ready and actionable and not service_failed.is_set() else console.poll()
            if command is None:
                if console.eof:
                    peer.stopped.wait(0.15)
                continue
            parts = command.strip().split()
            verb = parts[0].lower() if parts else ''
            if verb == 'crash':
                crash_process()
            elif verb == 'leave':
                reply = peer.leave({})
                if reply['status'] != 'LEFT':
                    log(reply.get('message', 'Could not leave the ring.'))
            elif verb in ('feature', 'release', 'leader'):
                if not peer.coordinator:
                    log('Coordination needs the order service; omit --peer-only')
                    continue
                action = {'feature': 'FEATURE_REQUEST', 'release': 'FEATURE_STOP', 'leader': 'COORD_STATUS'}[verb]
                try:
                    log(str(peer.coordinator.handle({'action': action})))
                except (OSError, ValueError) as error:
                    log(f'Coordination request pending or failed: {error}')
            elif verb == 'menu':
                resource = manage_menu(console, peer, args.config, None if args.peer_only else service_address)
            elif verb == 'topology':
                log('Ring: ' + ' -> '.join(m['restaurant_id'] for m in peer.snapshot()))
            elif verb in ('', 'ready', 'pickup', 'issue'):
                if len(parts) > 2:
                    log('Use ready ID, pickup ID, or issue ID.')
                    continue
                if len(parts) == 2:
                    order = next((o for o in active if o['order_id'] == parts[1]), None)
                elif verb == 'issue':
                    if len(active) != 1:
                        log('Use issue ORDER_ID. Active orders: ' + ', '.join(o['order_id'] for o in active))
                        continue
                    order = active[0]
                else:
                    order = actionable[0] if actionable else None
                if not order:
                    log('No matching pending order; waiting for the next handoff or new order.')
                    continue
                if verb == 'issue':
                    message = {'action': 'REPORT_ISSUE', 'role': 'restaurant'}
                elif order['status'] == 'ACCEPTED' and verb in ('', 'ready'):
                    message = {'action': 'UPDATE_ORDER_STATUS', 'status': 'READY_FOR_PICKUP'}
                elif order['status'] == 'WAITING_PICKUP_CONFIRMATION' and verb in ('', 'pickup'):
                    message = {'action': 'CONFIRM_PICKUP', 'role': 'restaurant'}
                else:
                    log('This order is waiting for another participant; use issue ID if needed.')
                    continue
                reply = reliable_rpc(service_address, {**message, 'order_id': order['order_id'],
                                     'restaurant_id': resource['restaurant_id']}, stop=peer.stopped)
                log(reply.get('message', reply.get('status')))
                observe(reply.get('order'))
                next_snapshot = 0
            else:
                log('Unknown command. Type help to see available commands.')
        return 0
    except KeyboardInterrupt:
        if peer:
            reply = peer.leave({})
            if reply['status'] != 'LEFT':
                log(reply.get('message', 'Could not leave the ring.'))
        else:
            log('Startup cancelled. Unfinished input was discarded.')
        return 0
    except (OSError, ValueError, KeyError, TypeError, EOFError) as error:
        log(f'Restaurant failed: {error}')
        if created:
            log(f'Your registration is saved. Retry with {restart_command(args.config, args.service, args.backup_service, args.peer_only)}.')
        return 1
    finally:
        if peer and peer.coordinator:
            peer.coordinator.stop.set()
        if subscription:
            subscription.close()
        if server:
            server.shutdown()
            server.server_close()


if __name__ == '__main__':
    raise SystemExit(main())
