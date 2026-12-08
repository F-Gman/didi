"""Central order state, authoritative menu pricing, TCP pub-sub and UDP multicast."""
import argparse
import socket
import threading
import uuid
import tempfile
from datetime import datetime, timezone
import json
import os
import time
from pathlib import Path
from storage import Store
from replication import ReplicaStore
from transactions import reserve_inventory, restore_inventory
from coordination import FEATURE_ACTIONS, feature_command

from common import (HOST, MULTICAST_GROUP, MULTICAST_INTERFACE, MULTICAST_PORT,
                    configure, envelope, log, log_detail, marshal, peer_address, response, rpc,
                    send_message, start_server, Console, crash_process, short_restaurant_name, money)


class OrderService:
    def __init__(self, multicast_port=MULTICAST_PORT, db_path=None, lease_seconds=8, leader_seconds=4, store=None, catalog_dir=None):
        self.store = store or Store(db_path or Path(__file__).resolve().parent / 'runtime' / 'didi.sqlite')
        self.catalog_dir = Path(catalog_dir) if catalog_dir is not None else Path(__file__).resolve().parent / 'data'
        self.orders = {}
        self.orders_lock = self.store.lock
        self.lease_seconds, self.leader_seconds = lease_seconds, leader_seconds
        self.subscribers = []
        self.standby_notice_shown = False
        self.subscribers_lock = threading.Lock()
        self.multicast_port = multicast_port

    def publish(self, event_type, order, request):
        event = envelope({'event_type': event_type, 'order_id': order['order_id'],
                          'request_id': request.get('request_id'), 'payload': dict(order)})
        wire = marshal(event)
        with self.subscribers_lock:
            log(f'PUB-SUB {event_type} order={order["order_id"]} -> {len(self.subscribers)} subscribers')
            for conn in self.subscribers[:]:
                try:
                    conn.sendall(wire)
                except OSError:
                    self.subscribers.remove(conn)
                    try:
                        conn.shutdown(socket.SHUT_RDWR)
                    except OSError:
                        pass
                    conn.close()

    def multicast(self, order, request):
        message = {'communication_type': 'GROUP_MULTICAST', 'target_group': 'DRIVERS_ZONE_A',
                   'request_id': request.get('request_id'), 'order_id': order['order_id'],
                   'restaurant_id': order['restaurant_id'], 'restaurant': order['restaurant'],
                   'destination': order['destination']}
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM, socket.IPPROTO_UDP) as sock:

            sock.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_TTL, 0)
            sock.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_LOOP, 1)
            sock.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_IF, socket.inet_aton(MULTICAST_INTERFACE))
            sock.sendto(marshal(message), (MULTICAST_GROUP, self.multicast_port))
        log(f'MULTICAST order={order["order_id"]} -> {MULTICAST_GROUP}:{self.multicast_port}')

    def inventory_labels(self, state):
        """Presentation names only; saved stock keys and quantities stay unchanged."""
        labels = {}
        for order in state['orders'].values():
            rid = order.get('restaurant_id', '')
            name = short_restaurant_name(order.get('restaurant', rid))
            for item in order.get('items', []):
                labels[rid + '/' + item['item_id']] = name + ' - ' + item['name']
        # Current menu names take precedence over historical order names.
        for path in sorted(self.catalog_dir.glob('*.json')):
            try:
                resource = json.loads(path.read_text(encoding='utf-8-sig'))
                if (not isinstance(resource, dict) or
                        not isinstance(resource.get('name'), str) or
                        not isinstance(resource.get('restaurant_id'), str) or
                        not isinstance(resource.get('menu'), list)):
                    continue
                name = short_restaurant_name(resource['name'])
                for item in resource['menu']:
                    if (isinstance(item, dict) and isinstance(item.get('item_id'), str)
                            and isinstance(item.get('name'), str)):
                        labels[resource['restaurant_id'] + '/' + item['item_id']] = name + ' - ' + item['name']
            except (OSError, ValueError, KeyError, TypeError):
                continue
        return labels

    def order_summaries(self, state):
        records = []
        def ordering(pair):
            key = pair[0]
            return (0, int(key)) if key.isascii() and key.isdecimal() else (1, key)
        for oid, order in sorted(state['orders'].items(), key=ordering):
            items = [{'name': item.get('name', item.get('item_id', 'Unknown')),
                      'quantity': item.get('quantity', 0),
                      'unit_price': money(item.get('unit_price_cents', 0)),
                      'subtotal': money(item.get('line_total_cents', 0))}
                     for item in order.get('items', [])]
            record = {'order_id': oid, 'customer': order.get('customer_name', 'Unknown'),
                      'restaurant': order.get('restaurant', order.get('restaurant_id', 'Unknown')),
                      'status': order.get('status', 'Unknown'), 'driver': order.get('assigned_driver'),
                      'destination': order.get('destination'), 'created_at': order.get('created_at'),
                      'item_count': sum(item['quantity'] for item in items),
                      'items': items, 'total': money(order.get('total_cents', 0)), 'currency': 'USD',
                      'confirmations': {flag: order.get(flag, False) for flag in (
                          'pickup_driver_confirmed', 'pickup_restaurant_confirmed',
                          'delivery_driver_confirmed', 'delivery_customer_confirmed')}}
            if order.get('status') == 'CANCELLED':
                record.update(cancelled_by=order.get('cancelled_by'),
                              reason=order.get('cancellation_reason'))
            records.append(record)
        return records

    @staticmethod
    def orders_json(records):
        # One field per line and one dish per line keep terminal JSON readable.
        lines = ['[']
        for number, record in enumerate(records):
            lines.append('  {')
            for index, (key, value) in enumerate(record.items()):
                suffix = ',' if index < len(record) - 1 else ''
                label = '    ' + json.dumps(key) + ': '
                if key == 'items':
                    lines.append(label + '[')
                    lines.extend('      ' + json.dumps(item, ensure_ascii=False) +
                                 (',' if i < len(value) - 1 else '') for i, item in enumerate(value))
                    lines.append('    ]' + suffix)
                else:
                    lines.append(label + json.dumps(value, ensure_ascii=False) + suffix)
            lines.append('  }' + (',' if number < len(records) - 1 else ''))
        lines.append(']')
        return '\n'.join(lines)

    def status_text(self, details=False, export_path=None):
        state = self.store.read()
        lines = ['Service status:']
        if isinstance(self.store, ReplicaStore):
            replica = self.store.handle({'action': 'REPL_STATUS'})
            lines.append(f'    Role: {replica["role"].upper()}')
            if details:
                policy = ('STANDBY' if replica['role'] == 'backup' else
                          'SINGLE_COPY' if replica['degraded'] else 'MIRRORED')
                lines.extend([f'    Write policy: {policy}',
                              f'    Replica sequence: {replica["sequence"]}',
                              f'    Snapshot saved: {"yes" if replica["ready"] else "not yet"}'])
        else:
            lines.append('    Role: STANDALONE')
            if details:
                lines.append('    Write policy: LOCAL_ONLY')
        lines.append(f'    Orders: {len(state["orders"])}')
        inventory = state.get('inventory', {})
        labels = {} if details else self.inventory_labels(state)
        lines.append('    Inventory (remaining portions):')
        if inventory:
            lines.extend(f'        {labels.get(key, key)}: {count}' for key, count in sorted(inventory.items()))
        else:
            lines.append('        No inventory entries yet.')
        text = self.orders_json(self.order_summaries(state))
        lines.extend(['', 'Order details (JSON):', text])
        if export_path is not None:
            path = Path(export_path)
            path.parent.mkdir(parents=True, exist_ok=True)
            temporary = None
            try:
                with tempfile.NamedTemporaryFile(mode='w', encoding='utf-8', dir=path.parent,
                                                 prefix='.' + path.name + '.', suffix='.tmp', delete=False) as out:
                    temporary = Path(out.name)
                    out.write(text + '\n')
                    out.flush()
                    os.fsync(out.fileno())
                os.replace(temporary, path)
            finally:
                if temporary is not None and temporary.exists():
                    temporary.unlink()
            lines.append('JSON saved: ' + str(path))
        return '\n'.join(lines)

    def update_stock(self, state, request):
        """Validate a live restaurant's own item, then cache/save with the command."""
        rid, item_id = request.get('restaurant_id'), request.get('item_id')
        quantity = checked_stock(request.get('quantity'))
        peer = request.get('peer')
        address = peer_address(peer)
        if peer.get('restaurant_id') != rid:
            raise ValueError('A restaurant may update only its own menu')
        proof = rpc(address, {'action': 'PING'}, timeout=2)
        if (proof.get('status') != 'OK' or proof.get('restaurant_id') != rid
                or not peer.get('session') or proof.get('session') != peer['session']):
            raise ValueError('Restaurant process session no longer matches')
        catalog = rpc(address, {'action': 'LOOKUP', 'restaurant_id': rid}, timeout=4)
        resource = catalog.get('resource', {})
        if catalog.get('status') != 'FOUND' or resource.get('restaurant_id') != rid:
            raise ValueError('Restaurant menu could not be verified')
        item = next((entry for entry in resource['menu'] if entry['item_id'] == item_id), None)
        if item is None:
            raise ValueError('Unknown menu item for this restaurant')
        state.setdefault('inventory', {})[rid + '/' + item_id] = quantity
        message = (f'Stock update confirmed: {resource["name"]} ({rid}) | '
                   f'{item["name"]} ({item_id}) set to {quantity} available portions.')
        return response(request, 'SUCCESS', restaurant_id=rid, item_id=item_id,
                        quantity=quantity, message=message)

    def prepare_order(self, request):
        name = request.get('customer_name')
        rid = request.get('restaurant_id')
        destination = request.get('destination', '1250 Bellflower Blvd, Long Beach, CA')
        if not isinstance(name, str) or not name.strip() or len(name) > 100:
            raise ValueError('customer_name must contain 1 to 100 characters')
        customer_id = request.get('customer_id')
        if customer_id is not None and (not isinstance(customer_id, str) or not 1 <= len(customer_id) <= 100):
            raise ValueError('customer_id must contain 1 to 100 characters')
        if not isinstance(rid, str) or not rid.strip():
            raise ValueError('restaurant_id is required')
        if not isinstance(destination, str) or not destination.strip() or len(destination) > 300:
            raise ValueError('destination must contain 1 to 300 characters')
        requested = request.get('items')
        if not isinstance(requested, list) or not 1 <= len(requested) <= 30:
            raise ValueError('Order needs 1 to 30 item entries')

        catalog_reply = rpc(peer_address(request.get('peer')), {'action': 'LOOKUP', 'restaurant_id': rid}, timeout=12)
        if catalog_reply.get('status') != 'FOUND':
            raise ValueError('Restaurant is unavailable through the peer overlay')
        catalog = catalog_reply['resource']
        if catalog.get('restaurant_id') != rid:
            raise ValueError('Peer returned the wrong restaurant')
        menu = {item['item_id']: item for item in catalog['menu']}
        items, used = [], set()
        total = 0
        for entry in requested:
            if not isinstance(entry, dict):
                raise ValueError('Each order item must be an object')
            item_id, quantity = entry.get('item_id'), entry.get('quantity')
            if not isinstance(item_id, str) or item_id not in menu or item_id in used:
                raise ValueError('Unknown or duplicate menu item')
            if type(quantity) is not int or not 1 <= quantity <= 99:
                raise ValueError('Quantity must be an integer from 1 to 99')
            item = menu[item_id]
            price = item['price_cents']
            if item.get('available') is not True:
                raise ValueError(f'{item_id} is sold out')
            if type(price) is not int or not 0 < price <= 100000:
                raise ValueError('Peer returned an invalid price')
            used.add(item_id)
            total += price * quantity
            items.append({'item_id': item_id, 'name': item['name'], 'quantity': quantity,
                          'unit_price_cents': price, 'line_total_cents': price * quantity})
        return {'created_at': datetime.now(timezone.utc).isoformat(timespec='seconds'),
                'restaurant_id': rid, 'restaurant': catalog['name'],
                'customer_name': name.strip(), 'destination': destination.strip(), 'items': items,
                'total_cents': total, 'status': 'ACCEPTED', 'assigned_driver': None,
                'customer_id': request.get('customer_id') or uuid.uuid4().hex, 'revision': 1,
                'pickup_driver_confirmed': False, 'pickup_restaurant_confirmed': False,
                'delivery_driver_confirmed': False, 'delivery_customer_confirmed': False,
                '_stock_limits': {k: checked_stock(v.get('stock', 20)) for k, v in menu.items()}}

    def process(self, request, prepared=None):
        action = request.get('action')
        if action == 'PLACE_ORDER':
            order = prepared

            self.orders[order['order_id']] = order
            return response(request, 'ORDER_CONFIRMED', **order_reply(order)), 'ORDER_CREATED', order
        oid = request.get('order_id')
        if not isinstance(oid, str) or oid not in self.orders:
            raise ValueError('Unknown order_id')
        order = self.orders[oid]
        if order['status'] in ('DELIVERED', 'CANCELLED'):
            raise ValueError(f'Order is already {order["status"]}; no further changes are allowed')
        driver = request.get('driver_name')
        if action == 'ACCEPT_ORDER':
            if not isinstance(driver, str) or not driver.strip() or len(driver) > 100:
                raise ValueError('driver_name must contain 1 to 100 characters')
            if order['assigned_driver'] is not None or order['status'] == 'DELIVERED':
                return response(request, 'ASSIGNMENT_REJECTED', message='Order was already taken'), None, order
            order['assigned_driver'] = driver
            return response(request, 'ASSIGNMENT_SUCCESS', **order_reply(order)), 'ORDER_TAKEN', order
        if action == 'UPDATE_ORDER_STATUS':
            if request.get('restaurant_id') != order['restaurant_id']:
                raise ValueError('Only the matching restaurant may mark this order ready')
            if request.get('status') != 'READY_FOR_PICKUP' or order['status'] != 'ACCEPTED':
                raise ValueError('Only an ACCEPTED order can become READY_FOR_PICKUP')
            order['status'] = 'READY_FOR_PICKUP'
            return response(request, 'SUCCESS', **order_reply(order)), 'ORDER_READY_FOR_PICKUP', order
        if action == 'CONFIRM_PICKUP':
            role = request.get('role')
            if role == 'driver':
                if not driver or driver != order['assigned_driver']:
                    raise ValueError('Only the assigned driver can confirm pickup')
                if order['status'] != 'READY_FOR_PICKUP':
                    raise ValueError('Food must be READY_FOR_PICKUP before driver pickup confirmation')
                order['pickup_driver_confirmed'] = True
                order['status'] = 'WAITING_PICKUP_CONFIRMATION'
                return response(request, 'SUCCESS', **order_reply(order)), 'ORDER_PICKUP_PENDING', order
            if role == 'restaurant':
                if request.get('restaurant_id') != order['restaurant_id']:
                    raise ValueError('Only the matching restaurant can confirm handoff')
                if order['status'] != 'WAITING_PICKUP_CONFIRMATION' or not order['pickup_driver_confirmed']:
                    raise ValueError('Wait for the driver to confirm pickup first')
                order['pickup_restaurant_confirmed'] = True
                order['status'] = 'PICKED_UP'
                return response(request, 'SUCCESS', **order_reply(order)), 'ORDER_PICKED_UP', order
            raise ValueError('Pickup role must be driver or restaurant')
        if action == 'COMPLETE_DELIVERY':
            if not driver or driver != order['assigned_driver']:
                raise ValueError('Only the assigned driver can report delivery')
            if order['status'] != 'PICKED_UP':
                raise ValueError('Both driver and restaurant must confirm pickup before delivery')
            order['delivery_driver_confirmed'] = True
            order['status'] = 'WAITING_DELIVERY_CONFIRMATION'
            return response(request, 'SUCCESS', **order_reply(order)), 'ORDER_DELIVERY_PENDING', order
        if action == 'CONFIRM_DELIVERY':
            if not request.get('customer_id') or request['customer_id'] != order['customer_id']:
                raise ValueError('Only the customer of this order can confirm receipt')
            if order['status'] != 'WAITING_DELIVERY_CONFIRMATION' or not order['delivery_driver_confirmed']:
                raise ValueError('Wait for the driver to report delivery first')
            order['delivery_customer_confirmed'] = True
            order['status'] = 'DELIVERED'
            return response(request, 'SUCCESS', **order_reply(order)), 'ORDER_DELIVERED', order
        if action == 'REPORT_ISSUE':
            role = request.get('role')
            allowed = ((role == 'customer' and request.get('customer_id') == order['customer_id']) or
                       (role == 'restaurant' and request.get('restaurant_id') == order['restaurant_id']) or
                       (role == 'driver' and driver and driver == order['assigned_driver']))
            if not allowed:
                raise ValueError('Only a participant of this order can report an issue')
            order['status'] = 'CANCELLED'
            order['cancelled_by'] = role
            order['cancellation_reason'] = 'A handoff issue was reported. Please contact DiDi service staff for assistance.'
            reply = order_reply(order)
            reply['message'] = f'Order {oid} cancelled. Please contact DiDi service staff for assistance.'
            return response(request, 'SUCCESS', **reply), 'ORDER_CANCELLED', order
        raise ValueError('Unknown order action')

    def close(self):
        self.store.close()

    def execute(self, request):
        """Atomic state + reply cache. Reads use snapshots, not pub-sub replay."""
        action = request.get('action')
        event_type = order = None
        with self.store.lock:
            state = self.store.read()
            self.orders = state['orders']
            for order in self.orders.values():
                order.setdefault('revision', 0)
                order.setdefault('customer_id', 'legacy-' + order['order_id'])
                for flag in ('pickup_driver_confirmed', 'pickup_restaurant_confirmed',
                             'delivery_driver_confirmed', 'delivery_customer_confirmed'):
                    order.setdefault(flag, False)
            if action in FEATURE_ACTIONS:
                try:
                    reply = feature_command(state, request, self.lease_seconds, self.leader_seconds)
                except (ValueError, KeyError, TypeError) as error:
                    reply = {'status': 'ERROR', 'message': str(error)}
                self.store.save(state)
                return response(request, **reply), None, None
            if action == 'GET_INVENTORY':
                return response(request, 'OK', inventory=state.get('inventory', {})), None, None
            if action == 'SET_STOCK':
                rid, item = request.get('restaurant_id'), request.get('item_id')
                if not all(isinstance(v, str) and v and '/' not in v for v in (rid, item)):
                    raise ValueError('Stock needs restaurant_id and item_id')
                quantity = checked_stock(request.get('quantity'))
                state.setdefault('inventory', {})[rid + '/' + item] = quantity
                self.store.save(state)
                log(f'STOCK {rid}/{item} available={quantity}')
                return response(request, 'OK', inventory=state['inventory']), None, None
            if action == 'GET_ORDER':
                order = self.orders.get(request.get('order_id'))
                return response(request, 'OK' if order else 'ERROR', order=order), None, None
            if action == 'GET_ORDERS':
                orders = list(self.orders.values())
                if request.get('restaurant_id'):
                    orders = [o for o in orders if o['restaurant_id'] == request['restaurant_id']]
                if request.get('driver_name'):
                    orders = [o for o in orders if o['assigned_driver'] == request['driver_name']]
                if request.get('available_only'):
                    orders = [o for o in orders if o['assigned_driver'] is None and o['status'] not in ('DELIVERED', 'CANCELLED')]
                if request.get('active_only'):
                    orders = [o for o in orders if o['status'] not in ('DELIVERED', 'CANCELLED')]
                after = request.get('after', '')
                if not isinstance(after, str):
                    raise ValueError('after must be an order ID string')
                orders = sorted((o for o in orders if o['order_id'] > after), key=lambda o: o['order_id'])
                page, size = [], 0
                for item in orders:
                    item_size = len(json.dumps(item, ensure_ascii=True).encode('utf-8'))
                    if page and (len(page) >= 20 or size + item_size > 40000):
                        break
                    page.append(item)
                    size += item_size
                cursor = page[-1]['order_id'] if page and len(page) < len(orders) else None
                return response(request, 'OK', orders=page, next_cursor=cursor), None, None
            key = request.get('request_id')
            if not isinstance(key, str) or not 1 <= len(key) <= 100:
                return response(request, 'ERROR', message='A stable request_id is required'), None, None
            body = {k: v for k, v in request.items() if k not in
                    ('request_id', 'message_id', 'sender_id', 'timestamp', 'lamport')}
            fingerprint = json.dumps(body, sort_keys=True, allow_nan=False)
            cached = state['requests'].get(key)
            if cached:
                if cached['fingerprint'] != fingerprint:
                    return response(request, 'ERROR', message='request_id was already used with a different command'), None, None
                log(f'REPLAY request={key}: returning committed result, no second state change')
                return response(request, **cached['reply']), None, None
            try:
                if action == 'UPDATE_STOCK':
                    reply = self.update_stock(state, request)
                    event_type = order = None
                else:
                    prepared = self.prepare_order(request) if action == 'PLACE_ORDER' else None
                    if prepared:
                        limits = prepared.pop('_stock_limits')
                        reserve_inventory(state, prepared, limits)
                        # Counter, order, stock and cached result share one durable commit.
                        current = state.get('next_order_number', 5009)
                        if type(current) is not int or current < 5009:
                            current = 5009
                        existing = [int(oid) for oid in self.orders
                                    if oid.isascii() and oid.isdecimal()]
                        number = max([5009, current] + [value + 1 for value in existing])
                        prepared['order_id'] = str(number)
                        state['next_order_number'] = number + 1
                    old_order = self.orders.get(request.get('order_id'), {})
                    before_cooking = old_order.get('status') == 'ACCEPTED'
                    reply, event_type, order = self.process(request, prepared)
                    if event_type == 'ORDER_CANCELLED' and before_cooking:
                        restore_inventory(state, order)
                    if event_type == 'ORDER_CREATED':
                        log(f'CHECKOUT reserved stock and created order={order["order_id"]}; commit pending')
                    if event_type and event_type != 'ORDER_CREATED':
                        order['revision'] += 1
                        reply['order'] = dict(order)
            except (ValueError, KeyError, TypeError, OSError) as error:
                # Unavailable menu is retryable; do not cache a transient lookup failure.
                log(f'COMMAND_REJECTED action={action}: {error}')
                return response(request, 'ERROR', message=str(error)), None, None
            plain = {k: v for k, v in reply.items() if k not in
                     ('message_id', 'request_id', 'sender_id', 'timestamp', 'lamport')}
            state['requests'][key] = {'fingerprint': fingerprint, 'reply': plain}

            if order:
                if len(json.dumps(order).encode('utf-8')) > 25000:
                    raise ValueError('Order is too large')
            self.store.save(state)
            return reply, event_type, order

    def handle_connection(self, conn, stream, request):
        store = self.store
        if not isinstance(store, ReplicaStore):
            return self._handle_application(conn, stream, request)
        action = request.get('action', '')
        if action.startswith('REPL_'):
            send_message(conn, response(request, **store.handle(request)))
            return
        if action == 'PING':
            send_message(conn, response(request, 'OK', role=store.role))
            return
        if action == 'GET_SERVICE_STATUS':
            with store.lock:
                status = store.handle({'action': 'REPL_STATUS'})
                status.update(orders=len(store.read()['orders']), inventory=store.read().get('inventory', {}))
                send_message(conn, response(request, **status))
            return
        with store.lock:
            if store.role != 'primary':
                if not self.standby_notice_shown:
                    log('STANDBY: waiting for promotion. If the old primary has stopped, type promote and Enter.')
                    self.standby_notice_shown = True
                send_message(conn, response(request, 'NOT_PRIMARY', message='Standby: promote manually after the old writer stops'))
                return
            if action != 'SUBSCRIBE_UPDATES':
                try:
                    store.ensure_current()
                except (OSError, ValueError) as error:
                    send_message(conn, response(request, 'RETRY', message=str(error)))
                    return
                try:
                    store.current_request = request.get('request_id')
                    return self._handle_application(conn, stream, request)
                except OSError as error:
                    send_message(conn, response(request, 'RETRY', message=str(error)))
                    return
                finally:
                    store.current_request = None
        # Persistent subscriber waits must never hold the SQLite/replication lock.
        return self._handle_application(conn, stream, request)

    def _handle_application(self, conn, stream, request):
        action = request.get('action')
        if action == 'PING':
            send_message(conn, response(request, 'OK'))
            return
        if action == 'SUBSCRIBE_UPDATES':
            conn.settimeout(2)
            with self.subscribers_lock:
                send_message(conn, response(request, 'SUBSCRIBED'))
                self.subscribers.append(conn)
            identity = request.get('role', 'anonymous')
            display_name = request.get('display_name')
            if isinstance(display_name, str) and display_name.strip() and len(display_name) <= 100:
                identity = f'{display_name.strip()} ({identity})'
            log(f'Subscriber joined: {identity}')
            try:
                while True:
                    try:
                        if not conn.recv(1024):
                            break
                    except socket.timeout:
                        continue
            finally:
                with self.subscribers_lock:
                    if conn in self.subscribers:
                        self.subscribers.remove(conn)
                log(f'Subscriber left: {identity}')
            return
        if action == 'REGISTER_COORDINATOR':
            candidate = request.get('candidate', {})
            address = peer_address(candidate)
            proof = rpc(address, {'action': 'PING'}, timeout=1)
            if proof.get('session') != candidate.get('session'):
                raise ValueError('Coordinator process session cannot be verified')
            for member in request.get('members', []):
                if int(member['restaurant_id'][1:]) <= int(candidate['restaurant_id'][1:]):
                    continue
                try:
                    higher = rpc(peer_address(member), {'action': 'PING'}, timeout=0.5)
                except OSError:
                    continue
                if higher.get('status') == 'OK':
                    raise ValueError('A higher-ID peer is alive; election must continue')
        # Publish serialized with command commits to preserve service event order.
        with self.orders_lock:
            reply, event_type, order = self.execute(request)
            if event_type:
                self.publish(event_type, order, request)
            if event_type == 'ORDER_CREATED':
                try:
                    self.multicast(order, request)
                    reply['offer_sent'] = True
                except OSError as error:
                    reply['offer_sent'] = False
                    log(f'Order committed but multicast failed: {error}; drivers can pull available orders')
            send_message(conn, reply)


def checked_stock(value):
    if type(value) is not int or not 0 <= value <= 10000:
        raise ValueError('Stock must be an integer from 0 to 10000')
    return value

def order_reply(order):
    return {'order_id': order['order_id'], 'order_status': order['status'],
            'total_cents': order['total_cents'], 'items': order['items'],
            'message': f'Order {order["order_id"]}: {order["status"]}',
            'customer_id': order['customer_id'], 'order': dict(order)}


def service_help(role):
    lines = [f'SERVICE HELP | current role: {role}',
             '  status  - show role, inventory and order JSON; save a JSON snapshot']
    if role != 'backup':
        lines.append('  stock RESTAURANT ITEM COUNT  - set remaining stock (admin), e.g. stock r3 roll 10')
    if role == 'backup':
        lines.append('  promote - become primary only after the old writer has stopped')
    lines.extend(['  crash   - simulate an abrupt process failure',
                  '  help    - show this help; it does not change data',
                  '  Ctrl+C  - stop normally; durable data stays saved'])
    return '\n'.join(lines)


def main():
    parser = argparse.ArgumentParser(description='DiDi orders: primary, backup, or standalone regression mode')
    parser.add_argument('role', nargs='?', choices=('primary', 'backup'))
    parser.add_argument('--port', type=int)
    parser.add_argument('--peer', help='Other service endpoint; default 6001 for primary, 6000 for backup')
    parser.add_argument('--authority', help='Shared local writer-lock path; both nodes must use the same path')
    parser.add_argument('--multicast-port', type=int, default=MULTICAST_PORT)
    parser.add_argument('--details', action='store_true')
    parser.add_argument('--db', help='Separate SQLite database for this service')
    parser.add_argument('--crash-on-request', help=argparse.SUPPRESS)
    args = parser.parse_args()
    from common import endpoint
    port = args.port or (6001 if args.role == 'backup' else 6000)
    store = None
    configure('SERVICE ' + str(port), args.details,
              log_label=lambda: 'BACKUP' if (store.role if store else args.role) == 'backup' else 'SERVICE',
              trace_messages=False)
    server = service = None
    monitor_stop = threading.Event()
    try:
        store = None
        if args.role:
            runtime = Path(__file__).resolve().parent / 'runtime'
            peer = endpoint(args.peer or ('127.0.0.1:6000' if port == 6001 else '127.0.0.1:6001'))
            store = ReplicaStore(args.db or runtime / f'service_{port}.sqlite', args.role, peer,
                                 args.authority or runtime / 'cluster.writer.lock')
            store.crash_on_request = args.crash_on_request
            if args.role == 'primary' and store.role == 'backup':
                log('Writer already active: returning node starts as BACKUP')
        service = OrderService(args.multicast_port, db_path=args.db, store=store)
        status_path = (Path(str(args.db) + '.orders.json') if args.db else
                       Path(__file__).resolve().parent / 'runtime' / f'orders_{port}.json')
        server = start_server(service, port)
        role = store.role.upper() if store else 'STANDALONE'
        replication = ('STANDBY' if store.role == 'backup' else 'CONNECTING') if store else 'LOCAL_ONLY'
        log(f'DiDi Order Service\n  Role: {role}\n  Replication: {replication}\n\nType help for commands.')
        log_detail(f'Listening on {HOST}:{port}; separate SQLite database; role={store.role if store else "standalone"}')
        if store:
            def monitor():
                reported = None
                was_ready = False
                while not monitor_stop.wait(1):
                    with store.lock:
                        if store.role != 'primary':
                            continue
                        try:
                            store.ensure_current()
                            was_ready = True
                            label = 'SINGLE_COPY' if store.degraded else 'CONNECTED'
                            message = f'DiDi Order Service\n  Role: PRIMARY\n  Replication: {label}'
                        except (OSError, ValueError) as error:
                            message = ('Replication unavailable; new writes are waiting.' if was_ready
                                       else 'Waiting for backup...')
                            log_detail('Replication diagnostic: ' + str(error))
                        if message != reported:
                            log(message)
                            reported = message
            threading.Thread(target=monitor, daemon=True).start()
        console = Console(help_text=lambda: service_help(store.role if store else 'standalone'))
        while True:
            command = console.poll()
            if command is None:
                if console.eof:
                    time.sleep(0.15)
                continue
            parts = command.strip().split()
            try:
                if parts == ['crash']:
                    crash_process()
                elif parts == ['promote']:
                    if not store:
                        raise ValueError('Promotion needs primary/backup mode')
                    store.promote()
                elif parts == ['status']:
                    with service.store.lock:
                        log(service.status_text(details=args.details, export_path=status_path))
                elif len(parts) == 4 and parts[0] == 'stock':
                    with service.store.lock:
                        if store:
                            store.ensure_current()
                        reply, _, _ = service.execute(envelope({'action': 'SET_STOCK', 'restaurant_id': parts[1],
                                                        'item_id': parts[2], 'quantity': int(parts[3])}))
                        log_detail(str(reply))
                else:
                    log('Unknown command. Type help to see available commands.')
            except (OSError, ValueError) as error:
                log(f'Command refused: {error}')
    except KeyboardInterrupt:
        log('Service stopped. Durable state stays saved; clients reconnect to the active service.')
        return 0
    except (OSError, ValueError) as error:
        log(f'Service failed: {error}')
        return 1
    finally:
        monitor_stop.set()
        if server:
            server.shutdown()
            server.server_close()
        if service:
            with service.store.lock:
                service.close()


if __name__ == '__main__':
    raise SystemExit(main())
