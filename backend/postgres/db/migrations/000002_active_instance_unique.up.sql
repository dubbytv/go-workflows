-- go-workflows#489: the existing (instance_id, execution_id) unique index
-- does not prevent two concurrent CreateWorkflowInstance calls with the
-- same instance_id (and different execution_ids) from both succeeding --
-- each satisfies that index individually. This partial index enforces the
-- real invariant directly in the schema: at most one row per instance_id
-- may be in the Active state (0) at any time, regardless of execution_id.
CREATE UNIQUE INDEX idx_instances_one_active_per_instance_id
ON instances (instance_id)
WHERE state = 0;
