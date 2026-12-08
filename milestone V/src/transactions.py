"""Inventory rules for one atomic checkout; state is saved by the service."""

def reserve_inventory(state, order, limits):
    inventory = state.setdefault('inventory', {})
    planned = {}
    for item in order['items']:
        key = order['restaurant_id'] + '/' + item['item_id']
        count = inventory.get(key, limits[item['item_id']])
        if count < item['quantity']:
            raise ValueError(f"OUT_OF_STOCK: {item['name']}; {count} portions remain")
        planned[key] = count - item['quantity']
    inventory.update(planned)
    order['inventory_reserved'] = True
    order['inventory_restored'] = False

def restore_inventory(state, order):
    if order.get('inventory_reserved') and (not order.get('inventory_restored')):
        for item in order['items']:
            key = order['restaurant_id'] + '/' + item['item_id']
            state['inventory'][key] += item['quantity']
        order['inventory_restored'] = True
