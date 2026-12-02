//go:build !e2e && !load && !rampup && !integration

package repository

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestChildSpawnReplayRecoversReservationWithoutDuplicatingRun(t *testing.T) {
	pool, cleanup := setupPostgresWithMigration(t)
	t.Cleanup(cleanup)
	ctx := context.Background()
	shared := newBatchTestRepository(pool).sharedRepository
	workflows := &workflowRepository{sharedRepository: shared}
	triggers := newTriggerRepository(shared)

	suffix := uuid.NewString()
	parentName := "replay-parent-" + suffix
	childName := "replay-child-" + suffix
	parentId := uuid.New()
	_, err := workflows.PutWorkflowVersion(ctx, internalTenantId, minimalWorkflowOpts(parentName, "v1", nil))
	require.NoError(t, err)
	parents, _, _, _, err := triggers.TriggerFromWorkflowNames(ctx, internalTenantId, []*WorkflowNameTriggerOpts{{
		ExternalId:      parentId,
		TriggerTaskData: &TriggerTaskData{WorkflowName: parentName, Data: []byte(`{}`)},
	}})
	require.NoError(t, err)
	require.Len(t, parents, 1)
	parent := parents[0]

	childKey := "embed"
	childIndex := int64(0)
	spawn := func() *WorkflowNameTriggerOpts {
		return &WorkflowNameTriggerOpts{TriggerTaskData: &TriggerTaskData{
			WorkflowName: childName, Data: []byte(`{}`),
			ParentExternalId: &parentId, ParentTaskId: &parent.ID, ParentTaskInsertedAt: &parent.InsertedAt.Time,
			ChildIndex: &childIndex, ChildKey: &childKey,
		}}
	}

	// A trigger that reserves an ID before checking registration can leave this
	// signal even though no child was ever created.
	orphaned := spawn()
	require.NoError(t, triggers.PopulateExternalIdsForWorkflow(ctx, internalTenantId, []*WorkflowNameTriggerOpts{orphaned}))
	require.NotEqual(t, uuid.Nil, orphaned.ExternalId)

	unknown := spawn()
	newKey := "unregistered"
	unknown.ChildKey = &newKey
	_, _, _, _, err = triggers.TriggerFromWorkflowNames(ctx, internalTenantId, []*WorkflowNameTriggerOpts{unknown})
	var missing *ErrNamesNotFound
	require.ErrorAs(t, err, &missing)
	require.Equal(t, []string{childName}, missing.Names)
	var reservations int
	err = pool.QueryRow(ctx, `SELECT count(*) FROM v1_task_event
		WHERE tenant_id = $1 AND task_id = $2 AND task_inserted_at = $3 AND event_key = $4`,
		internalTenantId, parent.ID, parent.InsertedAt, unknown.childSpawnKey()).Scan(&reservations)
	require.NoError(t, err)
	require.Zero(t, reservations, "a rejected trigger must roll back its reservation")

	_, err = workflows.PutWorkflowVersion(ctx, internalTenantId, minimalWorkflowOpts(childName, "v1", nil))
	require.NoError(t, err)

	type attempt struct {
		opts    *WorkflowNameTriggerOpts
		created int
		err     error
	}
	start := make(chan struct{})
	results := make(chan attempt, 2)
	for range 2 {
		go func() {
			opts := spawn()
			<-start
			tasks, _, _, _, err := triggers.TriggerFromWorkflowNames(ctx, internalTenantId, []*WorkflowNameTriggerOpts{opts})
			results <- attempt{opts: opts, created: len(tasks), err: err}
		}()
	}
	close(start)

	created := 0
	for range 2 {
		result := <-results
		require.NoError(t, result.err)
		require.Equal(t, orphaned.ExternalId, result.opts.ExternalId)
		created += result.created
	}
	require.Equal(t, 1, created)

	valid := spawn()
	tasks, _, _, _, err := triggers.TriggerFromWorkflowNames(ctx, internalTenantId, []*WorkflowNameTriggerOpts{valid})
	require.NoError(t, err)
	require.Empty(t, tasks)
	require.Equal(t, orphaned.ExternalId, valid.ExternalId)

	// A delayed queue message already carries the same reserved ID.
	tasks, _, _, _, err = triggers.TriggerFromWorkflowNames(ctx, internalTenantId, []*WorkflowNameTriggerOpts{orphaned})
	require.NoError(t, err)
	require.Empty(t, tasks)

	var persisted int
	err = pool.QueryRow(ctx, `SELECT count(*) FROM v1_task
		WHERE tenant_id = $1 AND parent_task_external_id = $2 AND child_key = $3`,
		internalTenantId, parentId, childKey).Scan(&persisted)
	require.NoError(t, err)
	require.Equal(t, 1, persisted)

	bulkKey := "bulk"
	first, second := spawn(), spawn()
	first.ChildKey, second.ChildKey = &bulkKey, &bulkKey
	tasks, _, _, _, err = triggers.TriggerFromWorkflowNames(ctx, internalTenantId, []*WorkflowNameTriggerOpts{first, second})
	require.NoError(t, err)
	require.Len(t, tasks, 1)
	require.Equal(t, tasks[0].ExternalID, first.ExternalId)
	require.Equal(t, first.ExternalId, second.ExternalId)
}
