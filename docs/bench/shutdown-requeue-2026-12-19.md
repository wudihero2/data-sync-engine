# Graceful CDC shutdown requeue

The regression executor returns Ok only after shutdown. Before the fix, its work item was completed and the survivor leased zero items; after the fix the same test passes. The dispatcher samples shutdown immediately after execute_split returns and retries a drained item instead of completing it. Normal successful execution still completes. PG expires the lease and clears done; local does the equivalent; k8s delegates to local, so all three make retries immediately eligible.

Validation: three worker_local tests passed; worker and systest all-target/all-feature Clippy passed with warnings denied. Required live scale_out_it passed with seed 47957: all 20 tables automatically moved to the two surviving workers in 26.28 seconds after SIGTERM, distributed 8/12. All 20 raw views matched Oracle row for row; holes, write gate and work queue were clean. 77 checkpoint samples never went backwards. Test databases and Oracle users were cleaned up.

## Rebalancing proposal (not implemented)

The three newly added workers acquired zero tables until incumbents shut down. Introduce cooperative ownership assignment using live worker membership and stable weighted rendezvous hashing per table. Incumbents whose assignment changes should drain at a checkpoint boundary, release the table lease, then requeue the stream; the intended owner should preferentially claim it while other workers retain a timeout fallback for failed assignees. Bound concurrent handoffs and add a membership stabilization interval to avoid churn. Keep fencing and write-gate checks mandatory, and do not migrate across DataInit or SwitchSource barriers. Test scale-up convergence, oscillating membership, crash during handoff, and checkpoint continuity before enabling it.
