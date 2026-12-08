# DiDi Food Delivery - Milestone 5

A terminal-based distributed food delivery project with restaurant P2P lookup,
Bully-style coordinator election, Featured-slot mutual exclusion, atomic checkout,
primary-backup replication and manual service failover.

## Requirements

- Python 3.10 or newer. The verified environment is Windows.
- No extra Python packages are needed; SQLite is included with Python.
- Extract the entire ZIP before running. Keep the Python files and data folder together.
- Open a separate terminal for each process inside `src/`. From the milestone V folder, run `cd src` in each terminal first.

## Start the system

From the milestone V folder, enter the source folder first in each terminal:

```powershell
cd src
```

Then run these commands in separate terminals:

```powershell
python order_service.py primary
python order_service.py backup
python restaurant.py Burger
python restaurant.py Pizza
python restaurant.py Sushi
python restaurant.py Chicken
python driver.py An
python driver.py Alice
python customer.py
```

Wait for the primary to show CONNECTED before placing orders. A primary waiting
for backup can accept subscriptions, but checkout still waits for replication readiness.

Saved restaurants may start in any order. The first creates a ring; the next finds
a running saved peer and joins. Burger is optional as the first peer. Customer
lookup also discovers a live saved peer. Noodle is available with
`python restaurant.py Noodle`. Restaurant ports are 7001-7005; service ports are
6000 and 6001, all on localhost.

Customer defaults to John. Use `python customer.py Alice` to give a different name.
Type `help` in any running app for its commands. Add `--details` at startup to show
Lamport clocks and transport diagnostics, e.g. `python restaurant.py Sushi --details`.

## Place and complete an order

In customer, choose 2 to find a restaurant and view its menu. The selection is kept;
choose 1 to order there, or 2 to choose another restaurant. Choose 3 to exit.
Enter menu-number:quantity, e.g. `1:2,3:1`.

Follow these confirmations:

1. One driver presses Enter to claim the order.
2. The owning restaurant presses Enter when cooking is finished.
3. The assigned driver presses Enter to confirm pickup.
4. The restaurant presses Enter to confirm handoff to that driver.
5. The driver presses Enter after handing food to the customer.
6. The customer presses Enter to confirm receipt.

Only then is the order DELIVERED. Restaurants and drivers stay available.
There is no handoff confirmation timer. A participant can type `issue` to cancel
an unfinished order and receive the service-staff contact instruction.
Restaurant `issue ORDER_ID` selects a particular order. Closing an app alone does
not cancel an accepted order.

## Restaurant menu and stock

Type `menu` in a restaurant:

1. View menu
2. Add an item
3. Update a price
4. Change item availability
5. Rename an item
6. Remove an item
7. Update remaining stock
8. Back to restaurant commands

Follow the numbered questions and confirm with y. Use cancel to discard an edit.
Option 7 sets the remaining portion count; it does not add portions. Choose the
dish by its displayed number and enter a whole count from 0 to 10000. Stock changes
are committed at the active service and replicated. Dish edits are saved in local
JSON; confirmed orders retain their original items/prices. The separate restaurant
`stock ITEM COUNT` command has been removed.

Run `python restaurant.py new` to register a new restaurant while an existing saved
peer is running. Follow name/address/confirmation and optional dish setup prompts.
Run `python restaurant.py` later to choose a saved restaurant.

## Manual demonstration scenarios

### P2P and coordination

Use `topology` in a restaurant to see the ring. Browse another restaurant in customer
and show the lookup path. Use `leader` to identify the current coordinator.
At Burger, type `feature`; at Sushi, type `feature`. Only one holds the Featured
slot. At the holder, type `release` so the waiting restaurant can receive it.
Type `crash` at the elected restaurant to demonstrate replacement; restart it afterward.
Restaurant coordinator election is separate from service primary-backup failover.

### Concurrent checkout

At Sushi, type menu, choose 7, choose California Roll, set remaining stock to 1 and
confirm with y. Open two named customers; both select Sushi and request one roll.
Only one checkout can reserve the last portion; the other reports OUT_OF_STOCK.
Use service `status` to inspect the order and remaining stock. Resolve the accepted
order before repeating the scenario. Pre-cooking cancellation restores stock once;
cooked portions are not restored to sellable inventory.

### Service failure and recovery

Create an order and let a driver claim it. Type `status` at both services to compare
stored orders. Stop the active primary using `crash` or Ctrl+C. Clients wait and
reconnect; this does not cancel the order. At the synchronized backup, type `promote`
after the old writer has stopped. Finish the same order through its remaining steps.
Restart the old service with its original command. It joins as backup, catches up,
and the active service returns to CONNECTED. Manual promotion is intentional;
there is no automatic quorum election. A promoted survivor uses SINGLE_COPY until
its backup returns.

## Order numbers and status JSON

New accepted orders use 5009, 5010, 5011, and so on. The next number is saved with
checkout state and replicated. Retry returns the same committed order; restart and
promotion continue the sequence. Existing orders keep their original IDs/names.

In either service, type `status` to display its role, inventory and readable order
JSON: ID, customer, restaurant, destination, creation time, status, driver, items,
quantities, prices, total and handoff confirmations. item_count means total portions.
The command also writes `src/runtime/orders_6000.json` or `src/runtime/orders_6001.json` (relative to the milestone V folder).
These are on-demand snapshots; SQLite remains authoritative. Status does not
change orders. Metadata and raw stock IDs are shown with --details.

Runtime databases and snapshots are created automatically inside `src/runtime/`. This clean package
contains no old orders. Keep an existing runtime folder when demonstrating recovery;
do not delete it while services are running.

## Files and recorded demo

- [documents/Final_Report.pdf](documents/Final_Report.pdf): architecture, milestone history, design, limitations and recorded verification.
- [documents/Contribution_Report_Milestone_5.docx](documents/Contribution_Report_Milestone_5.docx): the contribution table supplied by the group.
- [videos/video_links.txt](videos/video_links.txt): three recorded video links, in viewing order.
- `src/` and `src/data/`: the application and saved restaurant menus.
- [repo/repo_link.txt](repo/repo_link.txt): the source repository link.

The videos demonstrate the core workflow and recovery. Current source also includes
later presentation refinements: John, sequential IDs, stock through menu option 7
and readable order JSON. The report contains selected recorded logs. Development
tests, raw log folders and supplementary guides are omitted from this minimal package.
The group handles its source-repository submission separately.
