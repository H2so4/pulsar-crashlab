# Evidence: broker kept bundles without their locks (2026-12-07)

Excerpts from `docker logs` of both brokers, captured at 11:12 UTC before anything was
restarted, for the finding in [findings.md](../findings.md). broker-1 was 172.19.0.9, broker-2
172.19.0.10 (compose network addresses). Lines are verbatim; lines not matching the patterns
named in each heading are omitted.

## broker-1, 11:06:00–11:07:30: session events, lock revalidation, re-acquisition
```
2026-12-07T11:06:12,506+0000 [metadata-store-event-10-1] INFO  org.apache.pulsar.broker.PulsarService - Received metadata service session event: ConnectionLost
2026-12-07T11:06:12,506+0000 [metadata-store-event-10-1] INFO  org.apache.bookkeeper.mledger.impl.ManagedLedgerFactoryImpl - Received MetadataStore session event: ConnectionLost
2026-12-07T11:06:39,316+0000 [metadata-store-event-10-1] INFO  org.apache.pulsar.broker.PulsarService - Received metadata service session event: SessionLost
2026-12-07T11:06:39,316+0000 [metadata-store-event-10-1] INFO  org.apache.bookkeeper.mledger.impl.ManagedLedgerFactoryImpl - Received MetadataStore session event: SessionLost
2026-12-07T11:07:19,834+0000 [metadata-store-event-10-1] INFO  org.apache.pulsar.broker.PulsarService - Received metadata service session event: Reconnected
2026-12-07T11:07:19,834+0000 [metadata-store-event-10-1] INFO  org.apache.bookkeeper.mledger.impl.ManagedLedgerFactoryImpl - Received MetadataStore session event: Reconnected
2026-12-07T11:07:19,834+0000 [metadata-store-event-10-1] INFO  org.apache.pulsar.broker.PulsarService - Received metadata service session event: ConnectionLost
2026-12-07T11:07:19,834+0000 [metadata-store-event-10-1] INFO  org.apache.bookkeeper.mledger.impl.ManagedLedgerFactoryImpl - Received MetadataStore session event: ConnectionLost
2026-12-07T11:07:19,836+0000 [metadata-store-coordination-service-15-1] INFO  org.apache.pulsar.metadata.coordination.impl.LeaderElectionImpl - Revalidating leadership for /loadbalance/leader, event:Reconnected
2026-12-07T11:07:26,998+0000 [metadata-store-event-10-1] INFO  org.apache.pulsar.broker.PulsarService - Received metadata service session event: Reconnected
2026-12-07T11:07:26,998+0000 [metadata-store-event-10-1] INFO  org.apache.bookkeeper.mledger.impl.ManagedLedgerFactoryImpl - Received MetadataStore session event: Reconnected
2026-12-07T11:07:27,004+0000 [metadata-store-coordination-service-15-1] INFO  org.apache.pulsar.metadata.coordination.impl.LeaderElectionImpl - Revalidating leadership for /loadbalance/leader, event:Reconnected
2026-12-07T11:07:27,005+0000 [metadata-store-zk-session-watcher-14-1] WARN  org.apache.pulsar.metadata.impl.ZKSessionWatcher - Ignoring ZooKeeper session state from a stale session. checkedSessionId: 0, currentSessionId: 72069929630040065, zkClientState: SyncConnected
2026-12-07T11:07:27,117+0000 [ZKC-connect-executor-0-EventThread] WARN  org.apache.pulsar.metadata.coordination.impl.LeaderElectionImpl - Failure when processing session event
2026-12-07T11:07:27,568+0000 [metadata-store-event-10-1] INFO  org.apache.pulsar.metadata.coordination.impl.ResourceLockImpl - Successfully re-acquired missing lock at /loadbalance/brokers/172.19.0.9:8080
```

No line for `/namespace/lab/demo/...` appears in broker-1's log after 11:06:00 (checked with
`grep namespace/lab/demo`), while its ownedNamespaces kept listing those bundles.

## broker-2, 11:09:50–11:09:54: ownership of lab/demo bundles
```
2026-12-07T11:09:53,759+0000 [pulsar-2-2] INFO  org.apache.pulsar.broker.namespace.OwnershipCache - Trying to acquire ownership of lab/demo/0x20000000_0x30000000
2026-12-07T11:09:53,759+0000 [pulsar-2-3] INFO  org.apache.pulsar.broker.namespace.OwnershipCache - Trying to acquire ownership of lab/demo/0x50000000_0x60000000
2026-12-07T11:09:53,760+0000 [pulsar-2-7] INFO  org.apache.pulsar.broker.namespace.OwnershipCache - Trying to acquire ownership of lab/demo/0xb0000000_0xc0000000
2026-12-07T11:09:53,760+0000 [pulsar-2-4] INFO  org.apache.pulsar.broker.namespace.OwnershipCache - Trying to acquire ownership of lab/demo/0xc0000000_0xd0000000
2026-12-07T11:09:53,775+0000 [metadata-store-event-10-1] INFO  org.apache.pulsar.metadata.coordination.impl.ResourceLockImpl - Acquired resource lock on /namespace/lab/demo/0x50000000_0x60000000
2026-12-07T11:09:53,776+0000 [metadata-store-event-10-1] INFO  org.apache.pulsar.metadata.coordination.impl.ResourceLockImpl - Acquired resource lock on /namespace/lab/demo/0xb0000000_0xc0000000
2026-12-07T11:09:53,779+0000 [metadata-store-event-10-1] INFO  org.apache.pulsar.metadata.coordination.impl.ResourceLockImpl - Acquired resource lock on /namespace/lab/demo/0x20000000_0x30000000
2026-12-07T11:09:53,780+0000 [metadata-store-event-10-1] INFO  org.apache.pulsar.metadata.coordination.impl.ResourceLockImpl - Acquired resource lock on /namespace/lab/demo/0xc0000000_0xd0000000
2026-12-07T11:09:53,923+0000 [pulsar-2-3] INFO  org.apache.pulsar.broker.namespace.OwnershipCache - Trying to acquire ownership of lab/demo/0xe0000000_0xf0000000
2026-12-07T11:09:53,928+0000 [metadata-store-event-10-1] INFO  org.apache.pulsar.metadata.coordination.impl.ResourceLockImpl - Acquired resource lock on /namespace/lab/demo/0xe0000000_0xf0000000
```

## Both brokers, 11:09:59–11:10:01: partition 0 ledgers created and fenced (first 4 each)
```
broker-1| 2026-12-07T11:09:59,068+0000 [BookKeeperClientWorker-OrderedExecutor-5-0] ERROR org.apache.bookkeeper.client.LedgerHandle - Closing ledger 539 due to LedgerFencedException: Ledger has been fenced off. Some other client must have opened it to read
broker-1| 2026-12-07T11:09:59,068+0000 [BookKeeperClientWorker-OrderedExecutor-5-0] ERROR org.apache.bookkeeper.client.LedgerHandle - Closing ledger 539 due to LedgerFencedException: Ledger has been fenced off. Some other client must have opened it to read
broker-1| 2026-12-07T11:09:59,278+0000 [BookKeeperClientWorker-OrderedExecutor-4-0] ERROR org.apache.bookkeeper.client.LedgerHandle - Closing ledger 553 due to LedgerFencedException: Ledger has been fenced off. Some other client must have opened it to read
broker-1| 2026-12-07T11:09:59,278+0000 [BookKeeperClientWorker-OrderedExecutor-4-0] ERROR org.apache.bookkeeper.client.LedgerHandle - Closing ledger 553 due to LedgerFencedException: Ledger has been fenced off. Some other client must have opened it to read
broker-2| 2026-12-07T11:09:59,039+0000 [BookKeeperClientWorker-OrderedExecutor-2-0] ERROR org.apache.bookkeeper.client.LedgerHandle - Closing ledger 548 due to LedgerFencedException: Ledger has been fenced off. Some other client must have opened it to read
broker-2| 2026-12-07T11:09:59,039+0000 [BookKeeperClientWorker-OrderedExecutor-2-0] ERROR org.apache.bookkeeper.client.LedgerHandle - Closing ledger 548 due to LedgerFencedException: Ledger has been fenced off. Some other client must have opened it to read
broker-2| 2026-12-07T11:09:59,039+0000 [BookKeeperClientWorker-OrderedExecutor-2-0] ERROR org.apache.bookkeeper.client.LedgerHandle - Closing ledger 548 due to LedgerFencedException: Ledger has been fenced off. Some other client must have opened it to read
broker-2| 2026-12-07T11:09:59,039+0000 [BookKeeperClientWorker-OrderedExecutor-2-0] ERROR org.apache.bookkeeper.client.LedgerHandle - Closing ledger 548 due to LedgerFencedException: Ledger has been fenced off. Some other client must have opened it to read
```
