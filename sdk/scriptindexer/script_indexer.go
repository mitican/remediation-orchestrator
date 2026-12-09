// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptindexer

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/authz"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/indexer"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptworkflow"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
)

var indexBatchActivityTimeout = temporalutil.Timeout{
	StartToClose:    15 * time.Minute,
	ScheduleToClose: temporalutil.DefaultSlowTimeout.ScheduleToClose,
}

type WorkflowEvent struct {
	ID               int64           `db:"id"`
	WorkflowRunID    int64           `db:"workflow_run_id"`
	SequenceID       int             `db:"sequence_id"`
	EventType        string          `db:"event_type"`
	EventData        json.RawMessage `db:"event_data"`
	TimingInfo       json.RawMessage `db:"timing_info"`
	FunctionName     *string         `db:"function_name"`
	ActivityType     *string         `db:"activity_type"`
	Position         *string         `db:"position"`
	ParentSequenceID *int            `db:"parent_sequence_id"`
	EventTimestamp   *time.Time      `db:"event_timestamp"`
	CreatedAt        time.Time       `db:"created_at"`
}

type Config struct {
	BatchSize        int           `json:"batch_size"`
	PollInterval     time.Duration `json:"poll_interval"`
	EnabledScripts   []string      `json:"enabled_scripts"`
	EnableSchedules  bool          `json:"enable_schedules"`
	IgnoredFunctions []string      `json:"ignored_functions"`
}

func DefaultConfig() Config {
	return Config{
		BatchSize:        10,
		PollInterval:     time.Minute,
		EnabledScripts:   nil,
		EnableSchedules:  true,
		IgnoredFunctions: scriptworkflow.DefaultAnalysisIgnoredFunctions(),
	}
}

func validateAndNormalizeConfig(config Config) Config {
	if config.BatchSize <= 0 {
		config.BatchSize = 10
	}
	if config.BatchSize > 1000 {
		config.BatchSize = 1000
	}

	if config.PollInterval <= 0 {
		config.PollInterval = time.Minute
	}
	if config.PollInterval < time.Second {
		config.PollInterval = time.Second
	}
	if config.PollInterval > 24*time.Hour {
		config.PollInterval = 24 * time.Hour
	}

	return config
}

type ScriptIndexer struct {
	store   *ScriptStore
	indexer *indexer.Indexer
	server  *Server
	config  Config
}

func New(
	ctx context.Context,
	mainStore store.Store,
	pool *pgxpool.Pool,
	temporalClient client.Client,
	runtime *scriptrt.Runtime,
	logger *slog.Logger,
	config Config,
	worker worker.Worker,
	mux *authz.AuthorizedMux,
	tenantWorkflowExecutor *workflowexec.TenantExecutor,
	runtimeBuilder scriptworkflow.RuntimeBuilder,
	replayerOpts ...scriptworkflow.ReplayerOption,
) *ScriptIndexer {
	config = validateAndNormalizeConfig(config)
	analysisOptions := analysisReplayerOptions(config, runtimeBuilder, replayerOpts...)

	indexerConfig := indexer.IndexerConfig{
		BatchSize:      config.BatchSize,
		PollInterval:   config.PollInterval,
		EnabledScripts: config.EnabledScripts,
	}

	scriptStore := NewScriptStore(mainStore, pool)

	indexFn := func(ctx context.Context, run *indexer.IndexerRun) (resultErr error) {
		analysisLog, err := scriptworkflow.ReplayAndAnalyze(
			ctx, activity.GetClient(ctx), activity.GetLogger(ctx),
			runtime,
			run.WorkflowID, run.RunID,
			analysisOptions...,
		)
		if analysisLog != nil {
			defer func() {
				resultErr = errors.Join(resultErr, analysisLog.Close())
			}()
		}
		if err != nil {
			return fmt.Errorf("failed to analyze workflow: %w", err)
		}
		if err := scriptStore.BulkInsertNewEvents(ctx, run.ID, analysisLog); err != nil {
			return fmt.Errorf("failed to store events: %w", err)
		}
		// Replay values are more authoritative than Describe; overwrite if present.
		if analysisLog.WorkflowStatus != "" {
			run.Status = analysisLog.WorkflowStatus
		}
		if !analysisLog.WorkflowStartTime.IsZero() {
			run.StartedAt = analysisLog.WorkflowStartTime
		}
		if !analysisLog.WorkflowCloseTime.IsZero() {
			t := analysisLog.WorkflowCloseTime
			run.CompletedAt = &t
		}
		run.Analysis = buildScriptAnalysisUpdate(analysisLog)
		return nil
	}

	idx := indexer.NewIndexer(scriptStore, temporalClient, scriptStore, core.ScriptWorkflowName, indexFn, indexerConfig)
	server := NewServer(scriptStore, worker.TaskQueue(), mux.Authorizer(), tenantWorkflowExecutor)

	idx.IndexBatchActivityFn = temporalutil.RegisterActivity(
		worker,
		"scriptindexer", "index-batch",
		idx.IndexBatchActivity,
		indexBatchActivityTimeout,
	)

	idx.BulkReindexActivityFn = temporalutil.RegisterActivity(
		worker,
		"scriptindexer", "bulk-reindex",
		idx.BulkReindexActivity,
		temporalutil.DefaultSlowTimeout,
	)

	retentionCleanupActivity := func(ctx context.Context, args indexer.RetentionCleanupArgs) (*indexer.RetentionCleanupResult, error) {
		metrics := idx.InitActivityMetrics(ctx)

		var deleted int64
		var hasMore bool
		var err error

		switch args.Phase {
		case "skipped_runs":
			deleted, hasMore, err = scriptStore.DeleteSkippedWorkflowRunsBatch(ctx, args.CutoffTime, indexer.RetentionSkippedRunsBatchSize)
		case "old_events":
			deleted, hasMore, err = scriptStore.DeleteOldEventsBatch(ctx, args.CutoffTime, indexer.RetentionBatchSize)
		default:
			return nil, fmt.Errorf("unknown retention phase: %s", args.Phase)
		}

		if err != nil {
			return nil, err
		}

		metrics.RecordRetentionDeleted(ctx, args.Phase, deleted)

		return &indexer.RetentionCleanupResult{
			Deleted:          deleted,
			BatchesProcessed: 1,
			HasMore:          hasMore,
		}, nil
	}

	idx.RetentionCleanupActivityFn = temporalutil.RegisterActivity(
		worker,
		"scriptindexer", "retention-cleanup",
		retentionCleanupActivity,
		temporalutil.Timeout{
			StartToClose: 30 * time.Minute,
		},
	)

	worker.RegisterWorkflow(indexer.IndexerWorkflowName, idx.IndexerWorkflow)
	worker.RegisterWorkflow(indexer.BulkReindexWorkflowName, idx.BulkReindexWorkflow)
	worker.RegisterWorkflow(indexer.RetentionWorkflowName, idx.RetentionWorkflow)

	scriptIndexer := &ScriptIndexer{
		store:   scriptStore,
		indexer: idx,
		server:  server,
		config:  config,
	}

	server.RegisterRoutes(mux)

	if config.EnableSchedules {
		if err := scriptIndexer.CreateOrUpdateSchedules(ctx, temporalClient, worker.TaskQueue()); err != nil {
			logger.Error("Failed to start script indexer schedules", "error", err)
		}
	}

	return scriptIndexer
}

func analysisReplayerOptions(config Config, runtimeBuilder scriptworkflow.RuntimeBuilder, extraOpts ...scriptworkflow.ReplayerOption) []scriptworkflow.ReplayerOption {
	ignoredFunctions := make(map[string]bool, len(config.IgnoredFunctions))
	for _, fn := range config.IgnoredFunctions {
		ignoredFunctions[fn] = true
	}
	opts := []scriptworkflow.ReplayerOption{
		scriptworkflow.WithReplayLogging(false),
		scriptworkflow.WithAnalysisIgnoredFunctions(ignoredFunctions),
	}
	if runtimeBuilder != nil {
		opts = append(opts, scriptworkflow.WithReplayRuntimeBuilder(runtimeBuilder))
	}
	opts = append(opts, extraOpts...)
	return opts
}

func (si *ScriptIndexer) Server() *Server {
	return si.server
}

func (si *ScriptIndexer) Store() *ScriptStore {
	return si.store
}

func (si *ScriptIndexer) IsWorkflowNotFoundError(err error) bool {
	if si.indexer == nil {
		return false
	}
	return si.indexer.IsWorkflowNotFoundError(err)
}

func (si *ScriptIndexer) CreateOrUpdateSchedules(ctx context.Context, temporalClient client.Client, taskQueue string) error {
	if err := workflowexec.Global().CreateOrUpdateSchedule(ctx, temporalClient, workflowexec.GlobalScheduleRequest{
		ID:       "script-indexer",
		ActionID: "script-indexer-run",
		Options: client.ScheduleOptions{
			Spec: client.ScheduleSpec{
				Intervals: []client.ScheduleIntervalSpec{
					{Every: si.config.PollInterval},
				},
				Jitter: time.Second * 30,
			},
			Action: &client.ScheduleWorkflowAction{
				Workflow:  indexer.IndexerWorkflowName,
				TaskQueue: taskQueue,
				Args:      []any{},
			},
		},
	}); err != nil {
		return err
	}

	return workflowexec.Global().CreateOrUpdateSchedule(ctx, temporalClient, workflowexec.GlobalScheduleRequest{
		ID:       "script-indexer-retention",
		ActionID: "script-indexer-retention-run",
		Options: client.ScheduleOptions{
			Spec: client.ScheduleSpec{
				Intervals: []client.ScheduleIntervalSpec{
					{Every: time.Hour},
				},
				Jitter: 10 * time.Minute,
			},
			Action: &client.ScheduleWorkflowAction{
				Workflow:  indexer.RetentionWorkflowName,
				TaskQueue: taskQueue,
				Args:      []any{},
			},
		},
	})
}

// convertAnalysisEventToDBEvent converts a scriptworkflow.Event to a WorkflowEvent for database storage
func convertAnalysisEventToDBEvent(workflowRunID int64, event scriptworkflow.Event, eventData json.RawMessage) (*WorkflowEvent, error) {
	dbEvent := &WorkflowEvent{
		WorkflowRunID: workflowRunID,
		SequenceID:    event.GetSequenceID(),
		EventType:     string(event.GetType()),
		EventData:     eventData,
	}

	if timing := event.GetTiming(); timing != nil {
		timingData, _ := json.Marshal(timing)
		dbEvent.TimingInfo = timingData
		dbEvent.EventTimestamp = &timing.Timestamp
	}

	extractEventFields(dbEvent, event)

	return dbEvent, nil
}

// extractEventFields populates specific fields in the WorkflowEvent based on the event type
func extractEventFields(dbEvent *WorkflowEvent, event scriptworkflow.Event) {
	switch e := event.(type) {
	case *scriptworkflow.FunctionCallEvent:
		dbEvent.FunctionName = &e.Details.FunctionName
		if e.Details.Position != "" {
			dbEvent.Position = &e.Details.Position
		}

	case *scriptworkflow.FunctionReturnEvent:
		dbEvent.FunctionName = &e.Details.FunctionName
		if e.Details.FunctionCallSequenceID > 0 {
			dbEvent.ParentSequenceID = &e.Details.FunctionCallSequenceID
		}

	case *scriptworkflow.FunctionErrorEvent:
		dbEvent.FunctionName = &e.Details.FunctionName
		if e.Details.FunctionCallSequenceID > 0 {
			dbEvent.ParentSequenceID = &e.Details.FunctionCallSequenceID
		}

	case *scriptworkflow.ActivityStartEvent:
		dbEvent.ActivityType = &e.Details.ActivityType

	case *scriptworkflow.ActivityCompleteEvent:
		dbEvent.ActivityType = &e.Details.ActivityType

	case *scriptworkflow.ActivityFailEvent:
		dbEvent.ActivityType = &e.Details.ActivityType
	}
}

// buildScriptAnalysisUpdate constructs the script-specific analysis update from an AnalysisLog.
func buildScriptAnalysisUpdate(analysisLog *scriptworkflow.AnalysisLog) *store.WorkflowRunAnalysisUpdate {
	var scriptID *uuid.UUID
	if analysisLog.ScriptID != "" {
		if parsedID, err := uuid.Parse(analysisLog.ScriptID); err == nil {
			scriptID = &parsedID
		}
	} else if id, err := analysisLog.GetScriptID(); err == nil {
		if parsedID, err := uuid.Parse(id); err == nil {
			scriptID = &parsedID
		}
	}

	scriptSHA256 := ""
	if analysisLog.ScriptBody != "" {
		scriptSHA256 = scriptrt.ContentsToHash(analysisLog.ScriptBody)
	} else if body, err := analysisLog.GetScriptBody(); err == nil {
		scriptSHA256 = scriptrt.ContentsToHash(body)
	}

	var workflowName *string
	if analysisLog.WorkflowName != "" {
		workflowName = &analysisLog.WorkflowName
	}

	return &store.WorkflowRunAnalysisUpdate{
		ScriptID:     scriptID,
		ScriptSHA256: scriptSHA256,
		WorkflowName: workflowName,
	}
}
