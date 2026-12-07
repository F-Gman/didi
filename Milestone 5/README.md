# DiDi Distributed Food Delivery Demo

A standard-library Python prototype for a distributed food-delivery workflow. It includes customer, restaurant, driver, peer-to-peer restaurant discovery, coordinator election, durable order transactions, synchronous primary-backup replication, and manual standby promotion.

## Requirements

- Python 3.9 or newer
- No third-party Python packages
- Run the processes on one computer using localhost. The driver demo uses UDP multicast; some VPNs and host firewalls may block multicast.

## Install and start

Open a terminal in this folder. Start each service in its own terminal.

1. Start the passive order replica:

   ```bash
   python order_service.py --port 6001 --db runtime/standby.sqlite --standby
   ```

2. Start the primary order service, configured to replicate synchronously to the standby:

   ```bash
   python order_service.py --port 6000 --db runtime/primary.sqlite --replica 127.0.0.1:6001
   ```

3. Start five restaurant/peer processes. Each later restaurant joins the first restaurant's P2P ring:

   ```bash
   python restaurant.py Burger
   python restaurant.py Pizza
   python restaurant.py Sushi
   python restaurant.py Chicken
   python restaurant.py Noodle
   ```

   Run each command in a separate terminal. The peer service uses ports 7001–7005. In any restaurant terminal, type `topology` to see current members. The customer performs the ring lookup and prints the path.

4. Start a driver:

   ```bash
   python driver.py "Alex Driver" --service 127.0.0.1:6000 --auto
   ```

5. Place an order in another terminal:

   ```bash
   python customer.py --peer 127.0.0.1:7001 --service 127.0.0.1:6000 --restaurant r1 --items burger:1,fries:1
   ```

   Interactive mode is also available by running `python customer.py`. For a faster end-to-end demo, run the driver with `--auto` and the customer with `--auto-confirm`.

## Transaction and replication behavior

- Each order command and its idempotency response are written together in one SQLite transaction. The stable `request_id` prevents a retried command from applying twice.
- After each committed state change, the primary sends a complete state snapshot with a monotonic sequence number to the standby and waits for an acknowledgement before returning success.
- The standby is read-only for application commands. It rejects stale sequence numbers and stores the order data, transaction-deduplication cache, coordinator state, and history.
- If the standby is unreachable, the primary logs the replication error and returns a retryable response. Customer and driver clients wait and retry the same request ID until the backup acknowledges it; an operation is not reported successful before that acknowledgement.
- Reads use the primary's current SQLite snapshot. Subscribers reconnect and resynchronize from `GET_ORDERS`.

## Failure and promotion demonstration

1. Place at least one order and confirm that the primary log says `Replica synchronized` or shows successful snapshot acknowledgements.
2. In the primary terminal, type `crash` and press Enter. This simulates an abrupt process failure. The standby remains alive with the latest acknowledged state.
3. Stop the standby with Ctrl+C so it releases its database lock.
4. Promote its database by starting it as a normal order service on port 6001:

   ```bash
   python order_service.py --port 6001 --db runtime/standby.sqlite
   ```

   Startup increments the service boot identifier and invalidates old coordinator leases, so a restaurant peer elects a coordinator again.
5. Start/restart the customer and driver clients with `--service 127.0.0.1:6001`. The driver's order snapshot will include any assigned orders and their persisted states. Place a new order to show writes continue after promotion.

Promotion is intentionally manual: this teaching demo does not have an external consensus/quorum mechanism to safely decide which node should become primary. Do not run both databases as writable primaries. The replica contains only state acknowledged by the primary before the crash.

## Reproduce the P2P and coordination scenarios

- P2P lookup: run at least two restaurants, then run `python customer.py --lookup-only --peer 127.0.0.1:7001 --restaurant r2`. The output includes the lookup path and any unreachable peers bypassed.
- Coordinator: in restaurant terminals, type `leader`; type `feature` to request the featured-restaurant slot and `release` to give it up. Stop the elected restaurant abruptly to see the Bully election choose a live higher-ID peer, when available.
- Service replication: use `python order_service.py` with the flags above. `REPLICA_STATUS` can be queried with a small Python client or by inspecting the standby logs; the state sequence increases after commits.
- Failure detection: stop a peer or the order service and observe failed RPCs, retry logs, coordinator lease expiry, peer bypass, and replica promotion.

## Final report summary

The architecture, milestone history, replication model, transaction design, fault handling, limitations, and contribution table are in [`FINAL_REPORT.md`](FINAL_REPORT.md). Replace the contribution placeholders with the team's actual names and work before submitting. Use the README and report as the basis for the required video; the final recorded video link must be added by the team.

## Known limitations

- The order service uses a single primary and one passive backup. Promotion is manual and there is no quorum or split-brain prevention across partitions.
- Snapshots are synchronous but full-state copies, so write cost grows with the order history. This favors clarity over scale.
- If the primary crashes between its local commit and replica acknowledgement, a retry or manual review may be needed to determine the latest committed sequence.
- SQLite files are intended for local demo use; the service binds to loopback and is not production-secure or internet-deployable.
- Restaurant menus are static JSON. Payments, authentication, route optimization, and real customer PII handling are outside the prototype.
