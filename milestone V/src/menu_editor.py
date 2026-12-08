"""Small, guided local menu editor. Order inventory stays at the order service."""
from copy import deepcopy
import json
import os
from pathlib import Path
import re
import tempfile
from textwrap import fill

from common import log, log_detail, money, rpc, reliable_rpc

MENU_HELP = """MENU HELP
  Choose an option by number, then follow each numbered step.
  Enter a price in dollars without $, e.g. 8.50.
  Enter whole numbers for stock, e.g. 10.
  cancel or back - discard the current edit and return to the menu
  y / n         - save or discard at the confirmation step
  8             - close this editor and return to restaurant commands
  Enter here never confirms cooking or a pickup handoff."""


class CancelEdit(Exception):
    pass


def read_value(console, peer, prompt, parse):
    while True:
        text = console.read(prompt, stop=peer.stopped).strip()
        if text.lower() in ('cancel', 'back'):
            raise CancelEdit()
        try:
            return parse(text)
        except ValueError as error:
            log(f'Please try again: {error}')


def price_cents(text):
    if not re.fullmatch(r'[0-9]+(?:\.[0-9]{1,2})?', text):
        raise ValueError('Use dollars with up to two decimal places, for example 8.50.')
    whole, _, fraction = text.partition('.')
    if len(whole) > 4:
        raise ValueError('Price must be between 0.01 and 1000.00.')
    cents = int(whole) * 100 + int(fraction.ljust(2, '0') or '0')
    if not 1 <= cents <= 100000:
        raise ValueError('Price must be between 0.01 and 1000.00.')
    return cents


def stock_count(text):
    if not re.fullmatch(r'[0-9]{1,5}', text) or not 0 <= int(text) <= 10000:
        raise ValueError('Stock must be a whole number from 0 to 10000.')
    return int(text)


def item_name(text):
    if not 1 <= len(text) <= 100:
        raise ValueError('Enter a dish name containing 1 to 100 characters.')
    return text


def confirm(text):
    if text.lower() not in ('y', 'n'):
        raise ValueError('Type y to save or n to discard.')
    return text.lower() == 'y'


def show_menu(peer, service_address):
    resource = peer.resource
    inventory = None
    if service_address:
        try:
            reply = rpc(service_address, {'action': 'GET_INVENTORY'}, timeout=2)
            if reply.get('status') == 'OK':
                inventory = reply['inventory']
        except (OSError, ValueError, KeyError):
            pass
    lines = [f'{resource["name"]} - Menu management:']
    for number, item in enumerate(resource['menu'], 1):
        key = resource['restaurant_id'] + '/' + item['item_id']
        initial = item.get('stock', 20)
        if inventory is not None:
            stock = 'Remaining stock: ' + str(inventory.get(key, initial))
        elif service_address:
            stock = 'Remaining stock: unavailable'
        else:
            stock = 'Initial stock: ' + str(initial)
        selling = 'For sale' if item['available'] else 'Not for sale'
        lines.extend(['', f'    {number}. {item["name"]} ({item["item_id"]})',
                      f'       Price: {money(item["price_cents"])} | {selling} | {stock}'])
    if not resource['menu']:
        lines.extend(['', '    No menu items. Choose 2 to add your first dish.'])
    log('\n'.join(lines))


def choose_item(console, peer, steps=3):
    menu = peer.resource['menu']
    def parse(text):
        if not text.isascii() or not text.isdecimal() or not 1 <= int(text) <= len(menu):
            raise ValueError(f'Choose a menu item number from 1 to {len(menu)}.')
        return int(text) - 1
    return read_value(console, peer, f'Step 1/{steps}\n\n  Choose the item by its menu number.', parse)


def save_menu(peer, path, candidate):
    """Replace the file first, then publish an immutable menu snapshot for lookups."""
    encoded = json.dumps(candidate, indent=2, ensure_ascii=True, allow_nan=False) + '\n'
    if len(encoded.encode('utf-8')) > 40000:
        raise ValueError('Menu is too large for the demo message limit; no changes were saved.')
    path = Path(path)
    temporary = None
    try:
        with tempfile.NamedTemporaryFile(mode='w', encoding='utf-8', dir=path.parent,
                                         prefix='.' + path.name + '.', suffix='.tmp', delete=False) as stream:
            temporary = Path(stream.name)
            stream.write(encoded)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
        with peer.lock:
            peer.resource = candidate
    finally:
        if temporary is not None and temporary.exists():
            temporary.unlink()


def update_remaining_stock(console, peer, service_address):
    if service_address is None:
        raise ValueError('Live stock needs the order service; start without --peer-only.')
    show_menu(peer, service_address)
    if not peer.resource['menu']:
        log('No menu items to change. Choose 2 to add your first dish.')
        return
    item = peer.resource['menu'][choose_item(console, peer)]
    quantity = read_value(console, peer,
        f'Step 2/3\n\n  Item: {item["name"]}\n\n  How many portions are remaining?\n'
        '  Enter a whole number from 0 to 10000.\n  This replaces the current count; it does not add portions.', stock_count)
    review = fill(f'Set remaining stock for {item["name"]} to {quantity} portions.',
                  width=46, initial_indent='  ', subsequent_indent='  ')
    if not read_value(console, peer,
                      f'Step 3/3\n\n  Review your change\n\n{review}\n\nSave this change? (y/n):', confirm):
        log('Edit discarded. Remaining stock was not changed.')
        return
    reply = reliable_rpc(service_address, {'action': 'UPDATE_STOCK',
        'restaurant_id': peer.resource['restaurant_id'], 'peer': peer.me,
        'item_id': item['item_id'], 'quantity': quantity}, stop=peer.stopped)
    if reply.get('status') != 'SUCCESS':
        raise ValueError(reply.get('message', 'Stock update rejected'))
    log(f'Remaining stock updated: {item["name"]} - {quantity} portions.')


def manage_menu(console, peer, config_path, service_address=None, first_setup=False):
    previous_help = console.help_text
    console.help_text = ("FIRST DISH SETUP HELP\n"
                         "  y / n  - add a dish now or finish setup for later\n"
                         "  Follow each numbered step; price is dollars, stock is whole portions.\n"
                         "  cancel - discard the unfinished dish; choose n at the next add-dish question\n"
                         "  Saved dishes remain in your menu. Enter never confirms cooking here."
                         if first_setup else MENU_HELP)
    if first_setup:
        log("MENU SETUP\n\n  Type cancel to discard an unfinished dish.\n  Choose n at the add-dish question to finish.")
    else:
        log('Menu editor opened. Follow each step; type help for guidance or cancel to discard an edit.')
    try:
        while not peer.stopped.is_set():
            if first_setup:
                try:
                    prompt = ('Add another dish?\n  y / n:' if peer.resource['menu']
                              else 'Add your first dish?\n  y / n:')
                    if not read_value(console, peer, prompt, confirm):
                        break
                except CancelEdit:
                    break
                choice = '2'
            else:
                choice = console.read('MENU MANAGEMENT\n  1. View menu\n  2. Add an item\n  3. Update a price\n'
                                      '  4. Change item availability\n  5. Rename an item\n  6. Remove an item\n  7. Update remaining stock\n  8. Back to restaurant commands\nChoose an option (1-8):', stop=peer.stopped).strip().lower()
            if choice in ('8', 'cancel', 'back'):
                break
            if choice not in ('1', '2', '3', '4', '5', '6', '7'):
                log('Please enter a number from 1 to 8. Enter alone does not confirm an order here.')
                continue
            if choice == '1':
                show_menu(peer, service_address)
                continue
            candidate = deepcopy(peer.resource)
            try:
                if choice == '7':
                    update_remaining_stock(console, peer, service_address)
                    continue
                if choice == '2':
                    if len(candidate['menu']) >= 100:
                        raise ValueError('This demo supports up to 100 menu items.')
                    def new_id(text):
                        if not re.fullmatch(r'[a-z][a-z0-9_-]{0,31}', text):
                            raise ValueError('Use 1-32 lowercase letters, digits, _ or -; start with a letter, e.g. tuna.')
                        if any(item['item_id'] == text for item in candidate['menu']):
                            raise ValueError('That item ID already exists. Choose a different ID.')
                        if text in candidate.get('retired_item_ids', []):
                            raise ValueError('That ID belongs to a deleted item. Choose a new ID to keep old orders and stock separate.')
                        return text
                    ident = read_value(console, peer, 'Step 1/5\n\n  Enter a short new item ID.\n  Example: tuna_roll\n  Use lowercase letters, digits, _ or -.\n  Start with a letter; no spaces.', new_id)
                    name = read_value(console, peer, 'Step 2/5\n\n  What is the dish name?\n  Example: Tuna Roll', item_name)
                    price = read_value(console, peer, 'Step 3/5\n\n  Enter the price in dollars.\n  Example: 8.50 (without $)', price_cents)
                    stock = read_value(console, peer, 'Step 4/5\n\n  How many portions are initially available?\n  Enter a whole number from 0 to 10000.', stock_count)
                    candidate['menu'].append({'item_id': ident, 'name': name, 'price_cents': price,
                                              'available': True, 'stock': stock})
                    summary = f'Add {name} ({ident}) | Price: {money(price)} | Initial stock: {stock} | For sale'
                    step = 'Step 5/5'
                else:
                    show_menu(peer, service_address)
                    if not candidate['menu']:
                        log('No menu items to change. Choose 2 to add your first dish.')
                        continue
                    index = choose_item(console, peer, 2 if choice == '6' else 3)
                    item = candidate['menu'][index]
                    if choice == '3':
                        price = read_value(console, peer,
                                           f'Step 2/3\n\n  Item: {item["name"]}\n  Current price: {money(item["price_cents"])}\n\n  Enter the new price in dollars.\n  Example: 8.50', price_cents)
                        item['price_cents'] = price
                        summary = f'Change {item["name"]} ({item["item_id"]}) to {money(price)}'
                    elif choice == '4':
                        def selling(text):
                            if text not in ('1', '2'):
                                raise ValueError('Enter 1 for available or 2 for unavailable.')
                            return text == '1'
                        item['available'] = read_value(console, peer,
                            f'Step 2/3\n\n  Item: {item["name"]}\n\n  1. Available for new orders\n  2. Unavailable for new orders\nChoose 1 or 2 (remaining stock is kept):', selling)
                        summary = f'{item["name"]} ({item["item_id"]}): ' + ('For sale' if item['available'] else 'Not for sale')
                    elif choice == '5':
                        name = read_value(console, peer,
                            f'Step 2/3\n\n  Current name: {item["name"]}\n  Item ID: {item["item_id"]}\n\n  Enter the new dish name.\n  The item ID and stock stay the same.', item_name)
                        summary = f'Rename {item["name"]} ({item["item_id"]}) to {name}'
                        item['name'] = name
                    else:
                        summary = (f'Remove {item["name"]} ({item["item_id"]}) from the menu. '
                                   'Existing orders are kept; this item ID cannot be reused')
                        candidate['menu'].pop(index)
                        candidate.setdefault('retired_item_ids', []).append(item['item_id'])
                    step = 'Step 2/2' if choice == '6' else 'Step 3/3'
                review = fill(summary, width=46, initial_indent='  ', subsequent_indent='  ')
                if not read_value(console, peer, f'{step}\n\n  Review your change\n\n{review}\n\nSave this change? (y/n):', confirm):
                    log('Edit discarded. Menu was not changed.')
                    continue
                save_menu(peer, config_path, candidate)
                labels = {'2': 'Added', '3': 'Price updated', '4': 'Availability updated',
                          '5': 'Renamed to', '6': 'Removed'}
                dish_name = name if choice in ('2', '5') else item['name']
                log(f'{labels[choice]}: {dish_name}.')
                log_detail('Menu saved: ' + summary)

            except CancelEdit:
                log('Edit cancelled. Menu was not changed.')
            except (OSError, ValueError) as error:
                instruction = 'Retry or choose n at the next question.' if first_setup else 'Try again or choose 8 to return.'
                log(f'Menu was not changed: {error}. {instruction}')
    except EOFError:
        log('Menu input closed; any unfinished edit was discarded.')
    finally:
        console.help_text = previous_help
    if not first_setup:
        log('Menu editor closed. Back to restaurant commands; type help if needed.')
    return peer.resource
