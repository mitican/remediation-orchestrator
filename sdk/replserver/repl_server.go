// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package replserver

import (
	"context"
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"html"
	"html/template"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/authz"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/rbac"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/core"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/htmlutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/identity"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/router"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
)

//go:embed templates
var templateFS embed.FS

// Snippet is a named REPL script surfaced in the Create dialog and editor toolbar.
// See //tools/maestro_env_check/README.md.
type Snippet struct {
	ID       string `json:"id"`
	Name     string `json:"name"`
	Filename string `json:"-"`
	Content  string `json:"content"`
}

//go:embed scripts/*.star
var snippetScriptsFS embed.FS

var Snippets = []Snippet{
	{
		ID:       "maestro_node_health_check",
		Name:     "Remediation Orchestrator Node Health Check",
		Filename: "maestro_node_health_check.star",
	},
	{
		ID:       "maestro_single_node_validation",
		Name:     "Remediation Orchestrator Single Node Validation",
		Filename: "maestro_single_node_validation.star",
	},
	{
		ID:       "maestro_slurm_env_validation",
		Name:     "Remediation Orchestrator Slurm Env Validation",
		Filename: "maestro_slurm_env_validation.star",
	},
	{
		ID:       "maestro_ssh_validation",
		Name:     "Remediation Orchestrator SSH Validation",
		Filename: "maestro_ssh_validation.star",
	},
}

func init() {
	for i := range Snippets {
		body, err := snippetScriptsFS.ReadFile("scripts/" + Snippets[i].Filename)
		if err != nil {
			panic(fmt.Errorf("snippet %q: %w", Snippets[i].ID, err))
		}
		Snippets[i].Content = string(body)
	}
}

const replWorkflowName = "repl_session"

// REPLServer handles interactive REPL sessions
type REPLServer struct {
	worker                 worker.Worker
	rt                     *scriptrt.Runtime
	runner                 *REPLRunner
	requireAuth            bool // whether to require authentication
	store                  store.Store
	runtimeBuilder         RuntimeBuilder
	tenantWorkflowExecutor *workflowexec.TenantExecutor
}

// NewREPLServer creates a new REPL server.
// rb is optional; when non-nil, non-default-tenant sessions get a per-tenant runtime.
func NewREPLServer(worker worker.Worker, rt *scriptrt.Runtime, requireAuth bool, st store.Store, rb RuntimeBuilder, tenantWorkflowExecutor *workflowexec.TenantExecutor, opts ...REPLRunnerOption) *REPLServer {
	runner := NewREPLRunner(rt, worker, st, rb, opts...)

	// Register the workflow
	worker.RegisterWorkflow(replWorkflowName, GetREPLWorkflow(runner))

	return &REPLServer{
		worker:                 worker,
		rt:                     rt,
		runner:                 runner,
		requireAuth:            requireAuth,
		store:                  st,
		runtimeBuilder:         rb,
		tenantWorkflowExecutor: workflowexec.MustTenantExecutor(tenantWorkflowExecutor),
	}
}

// RegisterRoutes registers HTTP routes for the REPL server
func (rs *REPLServer) RegisterRoutes(m *authz.AuthorizedMux) {
	m.HandleFunc("GET /debug/repl", rbac.ScopeREPLRead, rs.replListHandler)
	m.HandleFunc("POST /debug/repl", rbac.ScopeREPLWrite, rs.startREPLHandler)
	m.HandleFunc("GET /debug/repl/{workflowID}", rbac.ScopeREPLRead, rs.sessionDetailHandler)
	m.HandleFunc("POST /debug/repl/{workflowID}/message", rbac.ScopeREPLWrite, rs.sendMessageHandler)
	m.HandleFunc("POST /debug/repl/{workflowID}/cancel", rbac.ScopeREPLWrite, rs.cancelExecutionHandler)
	m.HandleFunc("GET /debug/repl/{workflowID}/state", rbac.ScopeREPLRead, rs.getSessionStateHandler)
	m.HandleFunc("GET /debug/repl/{workflowID}/completions", rbac.ScopeREPLRead, rs.getCompletionsHandler)
	m.HandleFunc("GET /debug/repl/{workflowID}/completions/{moduleName}", rbac.ScopeREPLRead, rs.getModuleCompletionsHandler)
	m.HandleFunc("GET /debug/repl/{workflowID}/variables", rbac.ScopeREPLRead, rs.getVariablesHandler)
	m.HandleFunc("GET /debug/repl/{workflowID}/scripts", rbac.ScopeREPLRead, rs.getScriptNamesHandler)
	m.HandleFunc("GET /debug/repl/{workflowID}/scripts/{scriptName}/exports", rbac.ScopeREPLRead, rs.getScriptExportsHandler)
	m.HandleFunc("PUT /debug/repl/{workflowID}/name", rbac.ScopeREPLWrite, rs.updateSessionNameHandler)
	m.HandleFunc("GET /api/v1/repl/debug", rbac.ScopeREPLRead, rs.getCellAnalysisHandler)
}

// startREPLHandler starts a new REPL session
func (rs *REPLServer) startREPLHandler(w http.ResponseWriter, r *http.Request) {
	// Get user ID from request
	userID := router.UserFromRequest(r)

	// Handle authentication requirement
	if rs.requireAuth && userID == store.DefaultUser {
		http.Error(w, "Authentication required for REPL sessions", http.StatusUnauthorized)
		return
	}

	// Parse form data to get optional cluster_id, datacenter_id, and session_name parameters
	var clusterID, datacenterID, sessionName string

	if r.Header.Get("Content-Type") == "application/x-www-form-urlencoded" {
		if parseErr := r.ParseForm(); parseErr != nil {
			http.Error(w, "Failed to parse form data", http.StatusBadRequest)
			return
		}

		clusterID = r.Form.Get("cluster_id")
		datacenterID = r.Form.Get("datacenter_id")
		sessionName = strings.TrimSpace(r.Form.Get("session_name"))
	}

	if len(sessionName) > 32 {
		http.Error(w, "Session name must be 32 characters or less", http.StatusBadRequest)
		return
	}

	workflowID, err := rs.startWorkflow(r.Context(), userID, clusterID, datacenterID, sessionName)
	if err != nil {
		slog.ErrorContext(r.Context(), "failed to start REPL workflow", "error", err, "session", sessionName)
		http.Error(w, "Failed to start REPL session", http.StatusInternalServerError)
		return
	}

	// if an initial message was supplied, send it to the workflow
	if r.Header.Get("Content-Type") == "application/x-www-form-urlencoded" {
		if initalMessage := r.Form.Get("initialMessage"); initalMessage != "" {
			err = SendMessageSignal(r.Context(), temporalutil.ClientFromContext(r.Context()), workflowID, initalMessage, userID)
			if err != nil {
				slog.ErrorContext(r.Context(), "failed to send initial REPL message", "error", err, "workflow_id", workflowID)
				http.Error(w, "Failed to send initial REPL message", http.StatusInternalServerError)
				return
			}
		}
	}

	// Preserve tenant selection across the full-page redirect.
	// HX-Redirect causes a browser navigation (not an HTMX request), so the
	// X-Tenant-UUID header from sessionStorage is not sent.
	// Without ?tenant=, the middleware falls back to the default tenant
	// and overwrites sessionStorage, breaking per-tab tenant isolation.
	router.HXRedirect(w, r, fmt.Sprintf("/debug/repl/%s", workflowID))
}

// sessionDetailHandler renders the initial REPL session page shell
func (rs *REPLServer) sessionDetailHandler(w http.ResponseWriter, r *http.Request) {
	workflowID := r.PathValue("workflowID")
	if workflowID == "" {
		http.Error(w, "Workflow ID is required", http.StatusBadRequest)
		return
	}

	snippetsJSON, err := json.Marshal(Snippets)
	if err != nil {
		slog.ErrorContext(r.Context(), "failed to marshal snippets", "error", err)
		htmlutil.WriteInternalServerError(w, r, "Failed to marshal snippets")
		return
	}
	data := htmlutil.MapPage{
		"Title":             "REPL Session",
		"WorkflowID":        workflowID,
		"ContentLayoutType": "None",
		"SnippetsJSON":      template.JS(snippetsJSON),
	}

	// Render the HTML template shell. React will handle fetching data.
	htmlutil.RenderTemplateWithFuncs(r.Context(), templateFS, "templates/repl_detail.html", w, data, REPLTemplateHelpers())
}

func (rs *REPLServer) describeRunForTenant(w http.ResponseWriter, r *http.Request, workflowID string) (*workflowpb.WorkflowExecutionInfo, bool) {
	info, err := core.DescribeWorkflowForTenant(r.Context(), temporalutil.ClientFromContext(r.Context()), workflowID, "")
	if err != nil {
		if errors.Is(err, core.ErrWorkflowNotInTenant) {
			writeJSONError(w, "session not found", http.StatusNotFound)
		} else {
			writeJSONError(w, fmt.Sprintf("Failed to describe workflow: %v", err), http.StatusInternalServerError)
		}
		return nil, false
	}
	return info, true
}

// sessionCreatedBy returns the user who started the session, as recorded in
// its CreatedBy search attribute.
func sessionCreatedBy(info *workflowpb.WorkflowExecutionInfo) string {
	var createdBy string
	if sa := info.GetSearchAttributes(); sa != nil {
		if payload, ok := sa.GetIndexedFields()["CreatedBy"]; ok {
			if err := json.Unmarshal(payload.GetData(), &createdBy); err != nil {
				slog.Warn("failed to unmarshal CreatedBy search attribute", "error", err)
			}
		}
	}
	return createdBy
}

// requireSessionOwner writes 403 unless the caller started the session. A
// session runs as the user who started it, so only that user may change it.
func requireSessionOwner(w http.ResponseWriter, r *http.Request, workflowID, owner string) bool {
	caller := router.UserFromRequest(r)
	if caller == owner {
		return true
	}
	slog.Warn("rejected REPL write from a user who does not own the session", "caller", caller, "workflow_id", workflowID)
	writeJSONError(w, "REPL session belongs to a different user", http.StatusForbidden)
	return false
}

// sendMessageHandler sends a message to the workflow and returns JSON status
func (rs *REPLServer) sendMessageHandler(w http.ResponseWriter, r *http.Request) {
	if err := r.ParseForm(); err != nil {
		writeJSONError(w, "Invalid form data", http.StatusBadRequest)
		return
	}

	workflowID := r.PathValue("workflowID")
	if workflowID == "" {
		writeJSONError(w, "Workflow ID is required", http.StatusBadRequest)
		return
	}

	message := r.FormValue("message")
	if message == "" {
		writeJSONError(w, "Message is required", http.StatusBadRequest)
		return
	}

	// strip nbsp from contentEditable
	message = html.UnescapeString(message)
	message = strings.ReplaceAll(message, "\u00a0", " ")

	info, ok := rs.describeRunForTenant(w, r, workflowID)
	if !ok || !requireSessionOwner(w, r, workflowID, sessionCreatedBy(info)) {
		return
	}

	// Send the message to the workflow
	senderID := router.UserFromRequest(r)
	err := SendMessageSignal(r.Context(), temporalutil.ClientFromContext(r.Context()), workflowID, message, senderID)
	if err != nil {
		writeJSONError(w, fmt.Sprintf("Failed to send message: %v", err), http.StatusInternalServerError)
		return
	}

	// For !exit, wait for the workflow to complete so the client sees the final state
	if strings.TrimSpace(message) == "!exit" {
		waitCtx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
		defer cancel()
	waitLoop:
		for {
			desc, descErr := temporalutil.ClientFromContext(r.Context()).DescribeWorkflowExecution(waitCtx, workflowID, "")
			if descErr != nil {
				break
			}
			if desc.WorkflowExecutionInfo.Status != enums.WORKFLOW_EXECUTION_STATUS_RUNNING {
				break
			}
			select {
			case <-waitCtx.Done():
				break waitLoop
			case <-time.After(100 * time.Millisecond):
			}
		}
	}

	writeJSONResponse(w, map[string]string{"status": "ok"}, http.StatusOK)
}

// getSessionStateHandler returns the current list of messages and running status as JSON
func (rs *REPLServer) getSessionStateHandler(w http.ResponseWriter, r *http.Request) {
	workflowID := r.PathValue("workflowID")
	if workflowID == "" {
		writeJSONError(w, "Workflow ID is required", http.StatusBadRequest)
		return
	}

	info, err := core.DescribeWorkflowForTenant(r.Context(), temporalutil.ClientFromContext(r.Context()), workflowID, "")
	if err != nil {
		var notFound *serviceerror.NotFound
		switch {
		case errors.Is(err, core.ErrWorkflowNotInTenant):
			writeJSONError(w, "session not found", http.StatusNotFound)
		case errors.As(err, &notFound):
			writeJSONError(w, fmt.Sprintf("Session not found: %s", workflowID), http.StatusNotFound)
		default:
			writeJSONError(w, fmt.Sprintf("Failed to query workflow status: %v", err), http.StatusInternalServerError)
		}
		return
	}
	isRunning := info.Status == enums.WORKFLOW_EXECUTION_STATUS_RUNNING

	var chatMessages []ChatMessage
	// Only query messages if the workflow exists and might be running or recently completed
	// (Querying a completed workflow might still return the final state)
	chatMessages, err = rs.queryWorkflow(r.Context(), workflowID)
	if err != nil {
		// If query fails after description succeeded, it's an internal error
		writeJSONError(w, fmt.Sprintf("Failed to query workflow messages: %v", err), http.StatusInternalServerError)
		return
	}

	type sessionStateResponse struct {
		Messages    []ChatMessage `json:"messages"`
		IsRunning   bool          `json:"is_running"`
		StartedBy   string        `json:"started_by"`
		StartTime   time.Time     `json:"start_time"`
		SessionName *string       `json:"session_name"`
	}

	startedBy := sessionCreatedBy(info)

	var startTime time.Time
	if ts := info.GetStartTime(); ts != nil {
		startTime = ts.AsTime()
	}

	var sessionName *string
	sessionName, err = rs.store.GetREPLSessionName(r.Context(), workflowID)
	if err != nil {
		slog.Warn("Failed to get REPL session name", "workflow_id", workflowID, "error", err)
	}

	resp := sessionStateResponse{
		Messages:    chatMessages,
		IsRunning:   isRunning,
		StartedBy:   startedBy,
		StartTime:   startTime,
		SessionName: sessionName,
	}

	writeJSONResponse(w, resp, http.StatusOK)
}

// getCompletionsHandler returns the module documentation in JSON format for autocompletion.
// Queries the workflow session directly so tenant-specific modules are included.
func (rs *REPLServer) getCompletionsHandler(w http.ResponseWriter, r *http.Request) {
	workflowID := r.PathValue("workflowID")
	if workflowID == "" {
		writeJSONError(w, "Workflow ID is required", http.StatusBadRequest)
		return
	}

	if _, ok := rs.describeRunForTenant(w, r, workflowID); !ok {
		return
	}
	queryVal, err := temporalutil.ClientFromContext(r.Context()).QueryWorkflow(r.Context(), workflowID, "", "completions")
	if err != nil {
		writeJSONError(w, fmt.Sprintf("failed to query workflow completions: %v", err), http.StatusInternalServerError)
		return
	}

	var docs string
	if err := queryVal.Get(&docs); err != nil {
		writeJSONError(w, fmt.Sprintf("failed to decode workflow completions: %v", err), http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	w.Write([]byte(docs))
}

// getModuleCompletionsHandler returns one page of a module's documentation in JSON format.
// The optional cursor query parameter is the page's starting item index; a response
// with a nextCursor field means more pages remain.
func (rs *REPLServer) getModuleCompletionsHandler(w http.ResponseWriter, r *http.Request) {
	workflowID := r.PathValue("workflowID")
	if workflowID == "" {
		writeJSONError(w, "Workflow ID is required", http.StatusBadRequest)
		return
	}
	moduleName := r.PathValue("moduleName")
	if moduleName == "" {
		writeJSONError(w, "Module name is required", http.StatusBadRequest)
		return
	}

	cursor := 0
	if raw := r.URL.Query().Get("cursor"); raw != "" {
		var err error
		cursor, err = strconv.Atoi(raw)
		if err != nil || cursor < 0 {
			writeJSONError(w, "cursor must be a non-negative integer", http.StatusBadRequest)
			return
		}
	}

	if _, ok := rs.describeRunForTenant(w, r, workflowID); !ok {
		return
	}
	queryVal, err := temporalutil.ClientFromContext(r.Context()).QueryWorkflow(r.Context(), workflowID, "", "module_completions", moduleName, cursor)
	if err != nil {
		writeJSONError(w, fmt.Sprintf("failed to query workflow module completions: %v", err), http.StatusInternalServerError)
		return
	}

	var doc string
	if err := queryVal.Get(&doc); err != nil {
		writeJSONError(w, fmt.Sprintf("failed to decode workflow module completions: %v", err), http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	w.Write([]byte(doc))
}

// getVariablesHandler returns the current session's variables in JSON format.
func (rs *REPLServer) getVariablesHandler(w http.ResponseWriter, r *http.Request) {
	workflowID := r.PathValue("workflowID")
	if workflowID == "" {
		writeJSONError(w, "Workflow ID is required", http.StatusBadRequest)
		return
	}

	if _, ok := rs.describeRunForTenant(w, r, workflowID); !ok {
		return
	}
	queryVal, err := temporalutil.ClientFromContext(r.Context()).QueryWorkflow(r.Context(), workflowID, "", "variables")
	if err != nil {
		writeJSONError(w, fmt.Sprintf("Failed to query workflow variables: %v", err), http.StatusInternalServerError)
		return
	}

	var variables string
	err = queryVal.Get(&variables)
	if err != nil {
		writeJSONError(w, fmt.Sprintf("Failed to decode workflow variables: %v", err), http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	w.Write([]byte(variables))
}

// getScriptNamesHandler returns all uploaded script names for load() autocomplete.
func (rs *REPLServer) getScriptNamesHandler(w http.ResponseWriter, r *http.Request) {
	names, err := rs.store.GetAllScriptNames(r.Context())
	if err != nil {
		writeJSONError(w, fmt.Sprintf("failed to list scripts: %v", err), http.StatusInternalServerError)
		return
	}
	writeJSONResponse(w, names, http.StatusOK)
}

// getScriptExportsHandler returns the top-level exported names from a script for load() autocomplete.
func (rs *REPLServer) getScriptExportsHandler(w http.ResponseWriter, r *http.Request) {
	scriptName := r.PathValue("scriptName")
	if scriptName == "" {
		writeJSONError(w, "script name is required", http.StatusBadRequest)
		return
	}

	script, err := rs.store.GetLatestVersionOfScript(r.Context(), scriptName)
	if err != nil {
		writeJSONError(w, fmt.Sprintf("failed to fetch script: %v", err), http.StatusInternalServerError)
		return
	}

	exports := scriptrt.ExtractTopLevelNames(script.Contents)
	writeJSONResponse(w, exports, http.StatusOK)
}

// updateSessionNameHandler updates the session name for a REPL session.
func (rs *REPLServer) updateSessionNameHandler(w http.ResponseWriter, r *http.Request) {
	workflowID := r.PathValue("workflowID")
	if workflowID == "" {
		writeJSONError(w, "Workflow ID is required", http.StatusBadRequest)
		return
	}

	if err := r.ParseForm(); err != nil {
		writeJSONError(w, "Failed to parse form data", http.StatusBadRequest)
		return
	}

	sessionName := strings.TrimSpace(r.Form.Get("session_name"))
	if len(sessionName) > 32 {
		writeJSONError(w, "Session name must be 32 characters or less", http.StatusBadRequest)
		return
	}

	info, ok := rs.describeRunForTenant(w, r, workflowID)
	if !ok || !requireSessionOwner(w, r, workflowID, sessionCreatedBy(info)) {
		return
	}

	if err := rs.store.UpdateREPLSessionName(r.Context(), workflowID, sessionName); err != nil {
		writeJSONError(w, fmt.Sprintf("Failed to update session name: %v", err), http.StatusInternalServerError)
		return
	}

	name, err := rs.store.GetREPLSessionName(r.Context(), workflowID)
	if err != nil {
		slog.Warn("failed to read back session name after update", "workflow_id", workflowID, "error", err)
	}

	writeJSONResponse(w, map[string]any{"status": "ok", "session_name": name}, http.StatusOK)
}

// startWorkflow starts a new REPL workflow
func (rs *REPLServer) startWorkflow(ctx context.Context, userID, clusterID, datacenterID, sessionName string) (string, error) {
	workflowID := fmt.Sprintf("repl_%s", uuid.New().String())
	workflowOptions := client.StartWorkflowOptions{
		TaskQueue: rs.worker.TaskQueue(),
	}

	if rs.requireAuth {
		if userID == "" {
			return "", fmt.Errorf("user ID is required for authenticated REPL sessions")
		}
	}

	workflowOptions.TypedSearchAttributes = temporal.NewSearchAttributes(
		temporal.NewSearchAttributeKeyKeyword("CreatedBy").ValueSet(userID),
	)

	// Load initial feature flags and include in workflow args
	flags, err := rs.store.GetAllFeatureFlags(ctx)
	if err != nil {
		return "", fmt.Errorf("failed to load initial feature flags: %w", err)
	}

	var tenantUUID, tenantID, configTOML string
	var isMTSession bool
	if tc := tenant.FromContext(ctx); tc != nil {
		if u := tc.PrimaryTenantUUID(); u != nil {
			tenantUUID = u.String()
		}
		tenantID = tc.TenantID
		// Only engage MT module isolation for non-default tenants
		if (rs.runtimeBuilder != nil || rs.runner.tenantRuntimeBuilder != nil) && tc.TenantID != "" && tc.TenantID != tenant.DefaultTenantID {
			isMTSession = true
			if primary := tc.PrimaryTenant(); primary != nil {
				configTOML = primary.ConfigTOML
			}
		}
	}

	id := identity.ForUser(userID, workflowID).WithMissingTenantFields(identity.TenantIdentity{
		TenantUUID: tenantUUID,
		TenantID:   tenantID,
	})
	ctx = identity.WithIdentity(ctx, id)

	execution, err := rs.tenantWorkflowExecutor.Execute(ctx, temporalutil.ClientFromContext(ctx), workflowexec.TenantStartRequest{
		ID:      workflowexec.LogicalID(workflowID),
		Options: workflowOptions,
	}, replWorkflowName, REPLWorkflowArgs{
		UserID:              userID,
		ClusterID:           clusterID,
		DatacenterID:        datacenterID,
		SessionName:         sessionName,
		TenantUUID:          tenantUUID,
		ConfigTOML:          configTOML,
		IsMTSession:         isMTSession,
		InitialFeatureFlags: flags,
	})
	if err != nil {
		return "", fmt.Errorf("failed to start workflow: %w", err)
	}

	return execution.GetID(), nil
}

// queryWorkflow queries the workflow for its current messages
func (rs *REPLServer) queryWorkflow(ctx context.Context, workflowID string) ([]ChatMessage, error) {
	queryVal, err := temporalutil.ClientFromContext(ctx).QueryWorkflow(ctx, workflowID, "", "messages")
	if err != nil {
		return nil, fmt.Errorf("failed to query workflow: %w", err)
	}

	var chatMessages []ChatMessage
	err = queryVal.Get(&chatMessages)
	if err != nil {
		return nil, fmt.Errorf("failed to decode workflow state: %w", err)
	}

	return chatMessages, nil
}

// cancelExecutionHandler sends a cancel signal to the workflow
func (rs *REPLServer) cancelExecutionHandler(w http.ResponseWriter, r *http.Request) {
	workflowID := r.PathValue("workflowID")
	if workflowID == "" {
		writeJSONError(w, "Workflow ID is required", http.StatusBadRequest)
		return
	}

	messageID := r.FormValue("messageId")
	if messageID == "" {
		writeJSONError(w, "Message ID is required", http.StatusBadRequest)
		return
	}

	info, ok := rs.describeRunForTenant(w, r, workflowID)
	if !ok || !requireSessionOwner(w, r, workflowID, sessionCreatedBy(info)) {
		return
	}
	// Send the cancel signal to the workflow with the message ID
	err := SendCancelSignal(r.Context(), temporalutil.ClientFromContext(r.Context()), workflowID, messageID)
	if err != nil {
		writeJSONError(w, fmt.Sprintf("Failed to send cancel signal: %v", err), http.StatusInternalServerError)
		return
	}

	writeJSONResponse(w, map[string]string{"status": "ok"}, http.StatusOK)
}

func writeJSONResponse(w http.ResponseWriter, data interface{}, statusCode int) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(statusCode)
	if err := json.NewEncoder(w).Encode(data); err != nil {
		slog.Error("failed to encode JSON response", "error", err)
		// Attempt to write a plain text error if JSON encoding fails
		http.Error(w, `{"error":"Failed to encode JSON response"}`, http.StatusInternalServerError)
	}
}

func writeJSONError(w http.ResponseWriter, message string, statusCode int) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(statusCode)
	json.NewEncoder(w).Encode(map[string]string{"error": message})
}
