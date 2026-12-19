# Round 2 memory investigation

Live idle BE snapshot before the round 2 experiment; process-lifetime peaks cannot be attributed exclusively to the prior run.

```text
MemoryProfile:
  MemoryOverviewSnapshot:
     - PhysicalMemory(VmRSS) Current: 5.14 GB (Peak: 5.71 GB)
     - VirtualMemory(VmSize) Current: 33.54 GB (Peak: 33.93 GB)
    UntrackedMemory:
       - Memory Current: 3.68 GB (Peak: 3.89 GB)
    TrackedMemory:
       - Memory Current: 1.46 GB (Peak: 2.41 GB)
      TasksMemory:
         - Memory Current: 0 (Peak: 98.81 MB)
           - ReservedMemory Current: 0 (Peak: 186.47 MB)
        Details:
           - Compaction Current: 0 (Peak: 675.49 KB)
           - Load Current: 0 (Peak: 84.45 MB)
           - Other Current: 0 (Peak: 0)
           - Query Current: 0 (Peak: 95.78 MB)
           - SchemaChange Current: 0 (Peak: 0)
      MemtableMemory:
         - MemtableMemory Current: 0 (Peak: 2.52 MB)
      GlobalMemory:
         - Memory Current: 36.50 MB (Peak: 76.84 MB)
      JvmMemory:
         - HeapMemory Current: 449.00 MB (Peak: 449.00 MB)
         - NonHeapMemory Current: 39.00 MB (Peak: 39.00 MB)
      MetadataMemory:
         - Memory Current: 5.05 MB (Peak: 316.61 MB)
      CacheMemory:
         - Memory Current: 227.01 MB (Peak: 229.51 MB)
      JemallocMemory:
         - Memory Current: 738.22 MB (Peak: 1.80 GB)
        Details:
           - Cache Current: 614.27 MB (Peak: 1.71 GB)
           - Metadata Current: 123.95 MB (Peak: 123.95 MB)
  
```

Server and worker already set one bucket explicitly. Idle load and compaction memory are zero. Untracked memory dominates; no evidence yet supports changing DDL or batch sizing as a memory fix. No Doris settings were changed.

## After round 2 bootstrap

```text
MemoryProfile:
  MemoryOverviewSnapshot:
     - PhysicalMemory(VmRSS) Current: 5.20 GB (Peak: 5.71 GB)
     - VirtualMemory(VmSize) Current: 33.55 GB (Peak: 33.93 GB)
    UntrackedMemory:
       - Memory Current: 3.74 GB (Peak: 3.89 GB)
    TrackedMemory:
       - Memory Current: 1.45 GB (Peak: 2.41 GB)
      TasksMemory:
         - Memory Current: 0 (Peak: 98.81 MB)
           - ReservedMemory Current: 0 (Peak: 186.47 MB)
        Details:
           - Compaction Current: 0 (Peak: 675.49 KB)
           - Load Current: 0 (Peak: 84.45 MB)
           - Other Current: 0 (Peak: 0)
           - Query Current: 0 (Peak: 95.78 MB)
           - SchemaChange Current: 0 (Peak: 0)
      MemtableMemory:
         - MemtableMemory Current: 0 (Peak: 2.52 MB)
      GlobalMemory:
         - Memory Current: 27.64 MB (Peak: 76.84 MB)
      JvmMemory:
         - HeapMemory Current: 449.00 MB (Peak: 449.00 MB)
         - NonHeapMemory Current: 39.00 MB (Peak: 39.00 MB)
      MetadataMemory:
         - Memory Current: 6.79 MB (Peak: 316.61 MB)
      CacheMemory:
         - Memory Current: 230.09 MB (Peak: 230.09 MB)
      JemallocMemory:
         - Memory Current: 734.01 MB (Peak: 1.80 GB)
        Details:
           - Cache Current: 610.00 MB (Peak: 1.71 GB)
           - Metadata Current: 124.01 MB (Peak: 124.01 MB)
  
```

## During eight-permit workload (about four minutes)

```text
MemoryProfile:
  MemoryOverviewSnapshot:
     - PhysicalMemory(VmRSS) Current: 5.28 GB (Peak: 5.71 GB)
     - VirtualMemory(VmSize) Current: 33.74 GB (Peak: 33.93 GB)
    UntrackedMemory:
       - Memory Current: 3.26 GB (Peak: 3.89 GB)
    TrackedMemory:
       - Memory Current: 2.01 GB (Peak: 2.41 GB)
      TasksMemory:
         - Memory Current: 1.60 MB (Peak: 98.81 MB)
           - ReservedMemory Current: 0 (Peak: 186.47 MB)
        Details:
           - Compaction Current: 704.26 KB (Peak: 704.26 KB)
           - Load Current: 929.52 KB (Peak: 84.45 MB)
           - Other Current: 0 (Peak: 0)
           - Query Current: 4.00 KB (Peak: 95.78 MB)
           - SchemaChange Current: 0 (Peak: 0)
      MemtableMemory:
         - MemtableMemory Current: 0 (Peak: 2.52 MB)
      GlobalMemory:
         - Memory Current: 45.57 MB (Peak: 76.84 MB)
      JvmMemory:
         - HeapMemory Current: 449.00 MB (Peak: 449.00 MB)
         - NonHeapMemory Current: 39.00 MB (Peak: 39.00 MB)
      MetadataMemory:
         - Memory Current: 146.85 MB (Peak: 316.61 MB)
      CacheMemory:
         - Memory Current: 173.54 MB (Peak: 230.09 MB)
      JemallocMemory:
         - Memory Current: 1.18 GB (Peak: 1.80 GB)
        Details:
           - Cache Current: 1.06 GB (Peak: 1.71 GB)
           - Metadata Current: 125.39 MB (Peak: 125.39 MB)
  
```

## Pooled Oracle run, before SQL client cap

```text
MemoryProfile:
  MemoryOverviewSnapshot:
     - PhysicalMemory(VmRSS) Current: 5.15 GB (Peak: 5.15 GB)
     - VirtualMemory(VmSize) Current: 31.30 GB (Peak: 31.30 GB)
    UntrackedMemory:
       - Memory Current: 3.17 GB (Peak: 3.17 GB)
    TrackedMemory:
       - Memory Current: 1.97 GB (Peak: 2.44 GB)
      TasksMemory:
         - Memory Current: 31.96 MB (Peak: 66.94 MB)
           - ReservedMemory Current: 0 (Peak: 62.50 MB)
        Details:
           - Compaction Current: 48.00 KB (Peak: 671.23 KB)
           - Load Current: 63.92 MB (Peak: 66.92 MB)
           - Other Current: 0 (Peak: 0)
           - Query Current: 32.50 KB (Peak: 31.30 MB)
           - SchemaChange Current: 0 (Peak: 0)
      MemtableMemory:
         - MemtableMemory Current: 0 (Peak: 115.06 KB)
      GlobalMemory:
         - Memory Current: 73.43 MB (Peak: 73.43 MB)
      JvmMemory:
         - HeapMemory Current: 230.00 MB (Peak: 230.00 MB)
         - NonHeapMemory Current: 39.06 MB (Peak: 39.06 MB)
      MetadataMemory:
         - Memory Current: 283.23 MB (Peak: 283.23 MB)
      CacheMemory:
         - Memory Current: 134.71 MB (Peak: 134.71 MB)
      JemallocMemory:
         - Memory Current: 1.20 GB (Peak: 2.14 GB)
        Details:
           - Cache Current: 1.09 GB (Peak: 2.04 GB)
           - Metadata Current: 115.76 MB (Peak: 115.76 MB)
  
```

## Separate SQL connection bottleneck during pooled run

Worker logs report Doris error 1203: per-user limit 100 reached. Counts below are a mid-run snapshot, not whole-run totals.

```text
/tmp/dse-scale-57644_42-scale-worker-1.log
connection_limit_errors=2052 lease_loss_messages=89
/tmp/dse-scale-57644_42-scale-worker-2.log
connection_limit_errors=1594 lease_loss_messages=41
/tmp/dse-scale-57644_42-scale-worker-3.log
connection_limit_errors=948 lease_loss_messages=10
```

The Doris client previously used mysql_async default pool constraints. Each process now caps its shared SQL pool at 8 connections, without changing Doris settings.

## Configurable connection budget

`DSE_WORKER_DORIS_CONCURRENCY_LIMIT` (YAML `doris_concurrency_limit`, default 8) now controls the shared pipeline SQL pool and a separate HTTP request semaphore. Apply SQL, VISIBLE polling, DQ, purge and reconciliation share that SQL pool; apply does not open another pool. HTTP Stream Load and 2PC commit/abort share the HTTP semaphore, with idle HTTP pooling disabled.

For this PostgreSQL-backed benchmark each worker can open at most 8 Doris SQL sessions and run at most 8 HTTP requests, or 16 active client connections in total. Three workers consume at most 24 FE SQL sessions; HTTP connections do not consume the FE MySQL per-user session budget. A worker configured with Doris metadata/state has one additional SQL pool capped at 8 (16 SQL plus 8 HTTP). Server and benchmark observer connections are additional processes, outside the worker budget. No Doris server settings were changed.


## Default budget update (owner approved)

The default is now 32, configurable through `DSE_WORKER_DORIS_CONCURRENCY_LIMIT` (worker YAML `doris_concurrency_limit`). `Doris::new`, including standalone DataInit benchmark clients, reads that environment value too. A PG-backed worker has at most 32 SQL sessions plus 32 active HTTP requests; Doris metadata mode adds a second pool of up to 32 SQL sessions. Three PG-backed workers therefore allow 96 FE SQL sessions, before server and observer clients. The older measurements above used the eight-connection cap. The next run awaits the coordinator's VM restart and go-ahead.
