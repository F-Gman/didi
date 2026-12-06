# DiDi Distributed Food Delivery System — Final Report

## 1. System overview

DiDi is a small distributed food-delivery prototype. A customer discovers a restaurant through a peer-to-peer (P2P) restaurant ring, reads its menu, and places an order. Drivers receive group-multicast offers and claim orders through the order service. Restaurants prepare food and the driver/customer confirm pickup and delivery. A SQLite-backed order service records authoritative order state and replicates it to a passive backup.

## 2. Complete architecture

![DiDi system architecture](architecture.png)

The primary runs on TCP port 6000 and the standby on 6001. Restaurant peers run on 7001–7005. The primary is authoritative during normal operation; the standby accepts replicated snapshots and monitoring requests but rejects application writes. After primary failure, an operator stops the standby and restarts it as a regular order service using the standby database.

## 3. Milestones and completed features

1. **Initial architecture:** customer, restaurant, driver, and order-service processes communicate over localhost TCP; JSON-lines messages carry request IDs and Lamport timestamps.
2. **Distributed discovery and communication:** restaurants form a peer ring, forward lookup requests, expose topology, publish order updates to TCP subscribers, and multicast new order offers to the driver group.
3. **Coordination and workflow:** a Bully-style coordinator election selects a restaurant coordinator. The order service grants a fenced, leased featured-restaurant slot. Order state progresses through assignment, preparation, pickup confirmations, and delivery confirmation.
4. **Durability and idempotency:** order records and request-result deduplication are committed atomically to SQLite. Repeated request IDs return the stored result without repeating the state transition.
5. **Replication and failure recovery:** each committed state change is copied to the passive replica and acknowledged before a successful response. The operator can promote the acknowledged backup after a primary crash; clients reconnect to the promoted endpoint and fetch durable order snapshots.

## 4. Replication strategy and consistency

The system uses **synchronous primary-backup replication**. The primary serializes writes under the SQLite state lock, stores the updated complete state, increments `replica_seq`, sends the state to the standby, and waits for an acknowledgement of that sequence. The standby rejects stale sequences. This state includes orders, deduplication replies, and coordination metadata.

The consistency model is single-primary, **strongly ordered writes for acknowledged operations**: an operation is reported successful only after the replica acknowledges the state. Reads are served by the primary. While the standby is unavailable, new write attempts receive a retryable failure; clients should retry with the same request ID. There is a short uncertainty window if the primary stores a command locally and crashes before the replica acknowledges it. The replica can only recover acknowledged state.

## 5. Transaction design

A transaction includes any multi-step order state change. `OrderService.execute` validates the requested transition, updates the order, records the request fingerprint and exact reply, and commits them in one SQLite transaction. Examples include:

- `PLACE_ORDER`: validate the menu and server-side prices, create the order, and cache the response.
- `ACCEPT_ORDER`: atomically assign an available order to one driver; later competing assignments are rejected.
- `CONFIRM_PICKUP`: require a driver confirmation followed by the matching restaurant confirmation.
- `COMPLETE_DELIVERY` and `CONFIRM_DELIVERY`: require the assigned driver and then the customer to confirm delivery.

The stable request ID makes retries idempotent. Reusing the same ID with a different command is rejected.

## 6. Fault-tolerance design

- **Failure detection:** connection timeouts and failed TCP probes detect unavailable peers/services. Coordinator leases expire; restaurant peers run election logic when their coordinator stops responding. Peer lookup tracks unreachable nodes and tries another known successor.
- **Recovery:** customer/driver clients retry network calls and restore order state from snapshots after reconnecting. A replicated SQLite snapshot preserves the latest acknowledged state across order-service crash. An operator promotes the standby, then clients use its endpoint.
- **Service-side coordination:** coordinator sessions, terms, boot IDs, expiring leases, and fencing tokens prevent stale coordinators from controlling the featured slot after restart or election.
- **Order-service failover:** the backup is passive during normal operation. Promotion is manual and the prototype requires operators not to run both nodes as writable primaries.

## 7. Running the system

See [`README.md`](README.md) for software requirements, installation, service startup commands, end-to-end ordering, peer lookup, coordination actions, replication setup, failure injection, and promotion steps. The project uses Python's standard library only.

## 8. Final system limitations

- There are two order-service nodes and no quorum, consensus protocol, or automatic primary election. Manual promotion avoids automatic split-brain decisions but requires operator action.
- Full-state synchronous replication sends more data per update as history grows. A replicated write can also add latency or fail when the standby is unavailable.
- The primary may crash after its local SQLite commit but before replica acknowledgement; that final operation may not exist on the backup.
- Services bind to localhost, use no TLS or user authentication, and are intended for classroom demonstrations only.
- Static menus, payment processing, driver routing, real network deployment, and production data protection are outside the scope.

## 9. Contributions

Fill in the actual team member names and contributions. Do not submit the placeholders.

| Group member | Contribution |
|---|---|
| `[Member 1]` | `[Describe specific code, report, testing, or presentation work]` |
| `[Member 2]` | `[Describe specific code, report, testing, or presentation work]` |
| `[Member 3]` | `[Describe specific code, report, testing, or presentation work]` |
| `[Member 4, if applicable]` | `[Describe specific code, report, testing, or presentation work]` |

## 10. Final presentation / video plan

Add the team's video link at submission time. A concise walkthrough should show:

1. All services running and the system architecture.
2. Customer restaurant discovery, including the P2P lookup path.
3. An order being placed, claimed by a driver, prepared, picked up, and delivered.
4. Service logs showing TCP communication, multicast offer, coordinator election/featured-slot requests, and replica sequence acknowledgements.
5. A primary crash, manual standby promotion, client reconnection to port 6001, and a new order after recovery.
6. Each member's actual contribution.

