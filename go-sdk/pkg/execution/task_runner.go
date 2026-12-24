// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package execution

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"os"
	"runtime/debug"
	"slices"
	"strings"
	"time"

	"github.com/apache/airflow/go-sdk/internal/bundle"
	"github.com/apache/airflow/go-sdk/pkg/binding"
	"github.com/apache/airflow/go-sdk/pkg/execution/genmodels"
	"github.com/apache/airflow/go-sdk/pkg/sdkcontext"
	"github.com/apache/airflow/go-sdk/sdk"
)

// RunTask executes a task based on StartupDetails received from the supervisor.
//
// It looks up the task in the bundle, creates a CoordinatorClient for SDK
// calls, executes the task under its execution_timeout, and returns the terminal
// body to ship as the final response frame:
// one of genmodels.SucceedTask, TaskState, RetryTask, RescheduleTask, or DeferTask. A task that
// returns sdk.SkipTask ends as a skipped TaskState. A sensor that returns a
// *bundle.RescheduleRequest ends as RescheduleTask, and one that returns a *bundle.SensorFailure
// as a failed TaskState that no retry follows. A task from airflow.TriggerDagRun is the only one that
// defers, and RunTask runs it without a Go function. Any other task that Airflow starts with a
// next_method has no deferral to resume from, and fails before any of its code runs. When RunTask cannot
// resolve the execution_timeout, finds it has already elapsed, or arg_bindings is invalid, the
// task fails without running. A task whose do_xcom_push is false pushes no return_value XCom; the
// bundle says so through bundle.DoXComPushLookup. It also fails without running when the supervisor does not accept
// the execution_timeout, which the runtime sends after it reads the task's arguments. A task that
// runs past its execution_timeout fails; see enabledExecutionTimeout.Run.
//
// Serve decodes the details and rejects ones without start_date or a required ti field. RunTask
// does not check them again, so a StartupDetails built by hand needs StartDate set: with the zero
// time, the task's TaskInstance.StartDate is in the year 1.
//
// The supervisor owns the Execution-API state transitions, so the runtime only
// invokes the user's task function and returns its terminal response.
//
// ctx is the task's root context; Serve derives it from SIGINT/SIGTERM, so a
// cooperative task that honors ctx returns promptly on a supervisor shutdown.
func RunTask(
	ctx context.Context,
	b bundle.Bundle,
	details *genmodels.StartupDetails,
	comm *CoordinatorComm,
	logger *slog.Logger,
) any {
	task, exists := b.LookupTask(details.TI.DagID, details.TI.TaskID)
	if !exists {
		logger.Error("Task not registered",
			"dag_id", details.TI.DagID,
			"task_id", details.TI.TaskID,
		)
		return genmodels.TaskState{
			State:   genmodels.TaskStateStateRemoved,
			EndDate: genmodels.TimePtr(time.Now().UTC()),
		}
	}

	client := NewCoordinatorClient(comm, details.TI.ID)
	var declared *bundle.DeclaredAssets
	if lookup, ok := b.(bundle.AssetLookup); ok {
		if assets, ok := lookup.DeclaredAssets(details.TI.DagID, details.TI.TaskID); ok {
			declared = &assets
		}
	}
	assets, err := newRunAssets(details, declared, client, logger)
	// TaskStarted is the first message of the run, before any request: the supervisor builds the
	// placeholder task that listeners read from it, and fires the listener hooks only for a run that
	// sent it. So every return below it, a failure before the task's code included, comes after it.
	// A run context whose task_assets cannot be read has no assets to send but the declared ones.
	run := ownRunOf(ctx)
	if run != nil && run.info != nil {
		started := assets
		if err != nil {
			started = declaredRunAssets(declared)
		}
		sendTaskStarted(ctx, comm, logger, buildTaskStarted(*run.info, started))
	}

	if _, isTrigger := task.(*bundle.TriggerTask); !isTrigger {
		// Only a TriggerDagRun task defers, so no other task has a deferral to resume from. A
		// next_method on one means Airflow resumed a task instance that deferred under code that has
		// changed, such as a bundle that was replaced while the task was deferred. The task fails
		// before any of its code runs, as ADR-0029 decides, so this comes before the arguments of a
		// mapped instance are resolved, which sends a request and runs the Map callables, and before
		// the execution_timeout is sent.
		if nextMethod := ifaceString(details.TIContext.NextMethod); nextMethod != "" {
			return failUnresumableTask(ctx, logger, details, nextMethod)
		}
	}
	if err != nil {
		// Airflow sends the same run context on every try, so a retry fails the same way.
		return failTaskWithError(ctx, logger, false, err)
	}
	client.assets = assets

	// runtimeContext carries the task instance and Dag run that binding puts
	// on the task's airflow.Context. The scheduling timestamps live on the
	// nested dag_run object in the supervisor's TIRunContext schema. The base
	// context is a placeholder, because binding reads only the task instance
	// and Dag run from this value and builds the airflow.Context around the
	// live task context.
	ti := taskInstanceOf(details)
	sdkDagRun := dagRunOf(details, logger)
	ti.DagRun = &sdkDagRun
	runtimeContext := sdk.NewTIRunContext(context.Background(), ti, sdkDagRun)
	if run != nil && len(run.callbacks.OnExecute) > 0 {
		ctx = withOnExecute(ctx, func(ctx context.Context) {
			onExecute(ctx, logger, run.callbacks.OnExecute, ti, client)
		})
	}

	ctx = context.WithValue(ctx, sdkcontext.SdkClientContextKey, sdk.Client(client))
	ctx = context.WithValue(ctx, sdkcontext.TaskAssetsKey, sdkcontext.TaskAssets(assets))
	ctx = context.WithValue(ctx, sdkcontext.RuntimeContextKey, runtimeContext)
	ctx = bundle.WithSkipDownstreamTasks(ctx, client.skipDownstreamTasks)
	ctx = bundle.WithSensorRun(ctx, bundle.SensorRun{
		RescheduleCount: details.TIContext.TaskRescheduleCount,
		FirstStart:      utcPtr(details.TIContext.FirstTaskRescheduleStartDate),
		FetchFirstStart: client.getTaskRescheduleStartDate,
		Getenv:          os.Getenv,
	})
	ctx = context.WithValue(ctx, sdkcontext.XComSequenceKey, sdkcontext.XComSequenceFunc(
		func(ctx context.Context, taskID, key string) sdk.XComSequence {
			return newXComSequence(ctx, client, xcomSequenceRef{
				dagID: ti.DagID, runID: ti.RunID, taskID: taskID, key: key,
			})
		},
	))
	if loop := details.TIContext.Loop; loop != nil {
		ctx = context.WithValue(
			ctx, sdkcontext.LoopRunKey, newLoopRun(client, ti.DagID, ti.RunID, loop),
		)
	}

	// A mapped instance's arguments are resolved before execution_timeout is sent, as Python
	// resolves them before the task function it times: the sidecar's start, the Dag rebuild, the
	// XCom reads and the Map callables stay out of the supervisor's clock for the task.
	var resolved []binding.Arg
	mapped, isMappedInstance := mappedTaskOf(task, details)
	if isMappedInstance {
		var terminal any
		if resolved, terminal = resolveMappedArgs(ctx, b, mapped, details, comm, logger); terminal != nil {
			return terminal
		}
	}

	taskCtx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	timeout, err := resolveExecutionTimeout(
		ctx,
		taskCtx,
		cancel,
		details.TIContext.ExecutionTimeout,
		logger,
		client,
	)
	if err != nil {
		logger.Error("Unable to apply execution_timeout",
			"dag_id", details.TI.DagID,
			"task_id", details.TI.TaskID,
			"error", err,
		)
		return failTask(details.TIContext.ShouldRetry, err)
	}

	pushesReturnValue := true
	if lookup, ok := b.(bundle.DoXComPushLookup); ok {
		pushesReturnValue = lookup.PushesReturnValue(details.TI.DagID, details.TI.TaskID)
	}

	return runTask(
		taskCtx, task, details, client, timeout, logger, resolved, isMappedInstance,
		pushesReturnValue,
	)
}

func runTask(
	ctx context.Context,
	task bundle.Task,
	details *genmodels.StartupDetails,
	client *CoordinatorClient,
	timeout bundle.ExecutionTimeout,
	logger *slog.Logger,
	resolved []binding.Arg,
	isResolved bool,
	pushesReturnValue bool,
) any {
	// The runtime runs a TriggerDagRun task itself. It has no Go function to bind arguments to.
	if trigger, ok := task.(*bundle.TriggerTask); ok {
		if err := prepareAssets(ctx, logger, details, client.assets); err != nil {
			return endFailed(ctx, logger, details.TIContext.ShouldRetry, err)
		}
		// The task has no pre_execute, so its on-execute callbacks follow the assets step and come
		// before the deferral or the run it triggers, as Python's _run_pre_execute puts them.
		runOnExecute(ctx)
		var result any
		err := timeout.Run(func() {
			result = runTriggerDagRun(ctx, details, trigger.Spec, client, logger, defaultTriggerEnv)
		})
		if err != nil {
			return failTaskWithError(ctx, logger, details.TIContext.ShouldRetry, err)
		}
		if succeeded, ok := result.(genmodels.SucceedTask); ok {
			client.assets.apply(&succeeded)
			return succeeded
		}
		return result
	}

	args, err := resolved, error(nil)
	switch {
	case isResolved:
	case isKwargsTask(task):
		args, err = operatorKwargs(details)
	default:
		args, err = convertArgBindings(details.TIContext.ArgBindings)
	}
	if err != nil {
		logger.Error("Invalid arg_bindings spec from supervisor",
			"dag_id", details.TI.DagID,
			"task_id", details.TI.TaskID,
			"error", err,
		)
		var unbindable *unbindableError
		return failTask(details.TIContext.ShouldRetry && !errors.As(err, &unbindable), err)
	}

	if gate, ok := task.(*bundle.LoopGate); ok {
		return runLoopGate(ctx, gate, args, details, client, timeout, logger)
	}
	if operator, ok := bundle.OperatorTaskOf(task); ok {
		return runLifecycle(
			ctx,
			operator,
			args,
			details,
			client,
			timeout,
			logger,
			pushesReturnValue,
		)
	}
	return executeTask(ctx, task, args, timeout, details.TIContext.ShouldRetry, logger)
}

// failUnresumableTask returns the terminal body of a task that Airflow resumed with a next_method
// although it has no deferral: it fails, with a retry when should_retry is set. Airflow clears the
// next_method for a retry, so the retry runs the task from the start.
func failUnresumableTask(
	ctx context.Context,
	logger *slog.Logger,
	details *genmodels.StartupDetails,
	nextMethod string,
) any {
	var kwargs genmodels.NextKwargs
	if details.TIContext.NextKwargs != nil {
		kwargs = *details.TIContext.NextKwargs
	}
	message := resumeFailure(nextMethod, kwargs, logger)
	logger.ErrorContext(ctx, "Task cannot resume a deferral",
		"dag_id", details.TI.DagID,
		"task_id", details.TI.TaskID,
		"next_method", nextMethod,
		"error", message,
	)
	return failTask(details.TIContext.ShouldRetry, errors.New(message))
}

func isKwargsTask(task bundle.Task) bool {
	_, ok := task.(bundle.KwargsTask)
	return ok
}

// operatorKwargs reads the arguments of an operator task from ti_context.provider_operator, which
// Airflow builds from the _operator_kwargs of the serialized task. Its absence fails the task
// without a retry, since the same context arrives on every try.
func operatorKwargs(details *genmodels.StartupDetails) ([]binding.Arg, error) {
	operator := details.TIContext.ProviderOperator
	if operator == nil {
		return nil, &unbindableError{msg: "the run context has no provider_operator; " +
			"this operator needs an Airflow with Execution API 2027-02-28 or later"}
	}
	kwargs := genmodels.ArgBindings(operator.Kwargs)
	return convertArgBindings(&kwargs)
}

func taskInstanceOf(details *genmodels.StartupDetails) sdk.TaskInstance {
	return sdk.TaskInstance{
		DagID:     details.TI.DagID,
		RunID:     details.TI.RunID,
		TaskID:    details.TI.TaskID,
		MapIndex:  mapIndexPtr(details.TI.MapIndex),
		TryNumber: details.TI.TryNumber,
		MaxTries:  details.TIContext.MaxTries,
		StartDate: time.Time(details.StartDate).UTC(),
		// nil for an unmapped task: the supervisor sends the count only for a mapped one.
		ExpandedTICount: details.TIContext.ExpandedTICount,
	}
}

// dagRunOf builds the Dag run of the task instance from the run context the supervisor sent.
func dagRunOf(details *genmodels.StartupDetails, logger *slog.Logger) sdk.DagRun {
	return sdkDagRun(details.TIContext.DagRun, details.TI.DagID, details.TI.RunID, logger)
}

// sdkDagRun builds the Dag run that Airflow sent as dagRun, of the run dagID and runID name.
func sdkDagRun(dagRun genmodels.DagRun, dagID, runID string, logger *slog.Logger) sdk.DagRun {
	var conf map[string]any
	if dagRun.Conf != nil {
		conf = *dagRun.Conf
	}
	return sdk.DagRun{
		DagID:             dagID,
		RunID:             runID,
		LogicalDate:       (*time.Time)(dagRun.LogicalDate),
		DataIntervalStart: (*time.Time)(dagRun.DataIntervalStart),
		DataIntervalEnd:   (*time.Time)(dagRun.DataIntervalEnd),
		RunAfter:          time.Time(dagRun.RunAfter),
		RunType:           dagRun.RunType,
		Conf:              conf,
		StartDate:         utcPtr(dagRun.StartDate),
		ClearNumber:       dagRun.ClearNumber,
		PartitionKey:      nullableString(logger, "partition_key", dagRun.PartitionKey),
		PartitionDate:     utcPtr(dagRun.PartitionDate),
		Note:              nullableString(logger, "note", dagRun.Note),
		TriggeringUserName: nullableString(
			logger,
			"triggering_user_name",
			dagRun.TriggeringUserName,
		),
	}
}

// utcPtr returns the time t points to in UTC, or nil.
func utcPtr(t *genmodels.Time) *time.Time {
	if t == nil {
		return nil
	}
	utc := time.Time(*t).UTC()
	return &utc
}

// nullableString reads a nullable string field of the run context. A value of another type breaks
// the schema, so it is logged under field and read as nil.
func nullableString(logger *slog.Logger, field string, v any) *string {
	if v == nil {
		return nil
	}
	s, ok := v.(string)
	if !ok {
		logger.Warn("Ignoring a value that is not a string in the Dag run",
			"field", field, "type", fmt.Sprintf("%T", v))
		return nil
	}
	return &s
}

// failTaskWithError logs err and returns the terminal body of a task that fails with it.
func failTaskWithError(ctx context.Context, logger *slog.Logger, shouldRetry bool, err error) any {
	if errors.Is(err, sdk.TaskTimeout) {
		logger.ErrorContext(ctx, "Task timed out", "error", err)
	} else {
		logger.ErrorContext(ctx, "Task failed", "error", err)
	}
	return failTask(shouldRetry, err)
}

// failTask returns the terminal body of a task that fails with err: RetryTask when
// ti_context.should_retry is set, otherwise a FAILED TaskState.
func failTask(shouldRetry bool, err error) any {
	return failedBody(shouldRetry, failureText(err))
}

// failedBody returns the terminal body of a task that failed with the given text: RetryTask when
// shouldRetry is set, otherwise a FAILED TaskState. Both carry the text as error, which the
// supervisor keeps for a failure callback or a listener and does not send on to Airflow. A
// RetryTask sets no retry_reason: only a retry policy's decision or a reschedule bound does
// (ADR-0021 of the Lang SDKs), and the text of an error goes to the task log.
func failedBody(shouldRetry bool, text string) any {
	if shouldRetry {
		return genmodels.RetryTask{
			EndDate: genmodels.Time(time.Now().UTC()),
			Error:   text,
		}
	}
	return genmodels.TaskState{
		State:   genmodels.TaskStateStateFailed,
		EndDate: genmodels.TimePtr(time.Now().UTC()),
		Error:   text,
	}
}

// failureText is the text a failure reports as its error: the message of err, or its type when it has
// none, whole and without a limit. An invalid UTF-8 byte is replaced with U+FFFD, because the
// supervisor decodes the frame without a guard and a byte like that would end its loop.
func failureText(err error) string {
	return validText(errorMessage(err))
}

func errorMessage(err error) string {
	if message := err.Error(); message != "" {
		return message
	}
	return fmt.Sprintf("%T", err)
}

func validText(text string) string {
	return strings.ToValidUTF8(text, "\uFFFD")
}

// implementedBindingFields are the fields of an arg_bindings entry that this runtime reads or
// knows to be harmless. Any other field means Airflow expects behaviour that this version of
// go-sdk lacks.
var implementedBindingFields = map[string]bool{
	"name": true, "kind": true, "value": true, "value_schema": true, "from_default": true,
	"task_id": true, "apply_map": true, "kwarg": true, "fallback": true, "spread": true,
	"default": true, "group_arg": true,
}

// unbindableError is an entry that asks for something this runtime cannot do. RunTask fails the
// task without retry for it, because the same entry arrives on every try.
type unbindableError struct{ msg string }

func (e *unbindableError) Error() string { return e.msg }

func unbindablef(format string, a ...any) error {
	return &unbindableError{msg: fmt.Sprintf(format, a...)}
}

func errCannotBind(name, what, value string) error {
	return unbindablef(
		"Task argument %q has %s %q, which this version of go-sdk cannot bind; "+
			"upgrade it to match this Airflow release",
		name, what, value,
	)
}

// checkBindingFields refuses an entry that carries a field this runtime does not implement.
func checkBindingFields(name string, m map[string]any) error {
	if v, ok := m["kwarg"]; ok && v != nil {
		return errCannotBind(name, "the field", "kwarg")
	}
	if v, ok := m["spread"]; ok && v != nil && v != false {
		return errCannotBind(name, "the field", "spread")
	}
	if _, ok := m["fallback"]; ok {
		return errCannotBind(name, "the field", "fallback")
	}
	for _, field := range slices.Sorted(maps.Keys(m)) {
		if !implementedBindingFields[field] {
			return errCannotBind(name, "the field", field)
		}
	}
	if v, ok := m["apply_map"]; ok && v != nil && v != false {
		return unbindablef(
			"Task argument %q asks the runtime to apply Map callables, but a task handler has none",
			name,
		)
	}
	return nil
}

func convertArgBindings(specsPtr *genmodels.ArgBindings) ([]binding.Arg, error) {
	if specsPtr == nil || len(*specsPtr) == 0 {
		return nil, nil
	}
	specs := *specsPtr
	args := make([]binding.Arg, len(specs))
	for i, raw := range specs {
		m, ok := raw.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("arg_bindings[%d]: unexpected wire shape %T", i, raw)
		}
		name, ok := m["name"].(string)
		if !ok || name == "" {
			return nil, fmt.Errorf("arg_bindings[%d]: missing or empty name", i)
		}
		valueSchema, err := argValueSchema(m["value_schema"])
		if err != nil {
			return nil, fmt.Errorf("arg_bindings[%d] (%q): %w", i, name, err)
		}
		kind, _ := m["kind"].(string)
		switch kind {
		case "kwargs":
			return nil, errCannotBind(name, "binding kind", kind)
		case "param":
			return nil, unbindablef(
				"Task argument %q arrived unresolved, but Airflow resolves a mapped instance's "+
					"arguments before it starts a stub task, so this Airflow and this SDK "+
					"disagree about who resolves them",
				name,
			)
		case "xcom", "literal", "sequence":
		default:
			return nil, unbindablef("arg_bindings[%d]: unknown kind %q", i, kind)
		}
		if err := checkBindingFields(name, m); err != nil {
			return nil, err
		}
		switch kind {
		case "xcom", "sequence":
			taskID, ok := m["task_id"].(string)
			if !ok || taskID == "" {
				return nil, fmt.Errorf(
					"arg_bindings[%d] (%q): missing or empty task_id for %s kind",
					i,
					name,
					kind,
				)
			}
			if kind == "sequence" {
				args[i] = binding.SequenceArg{
					Kind:        kind,
					Name:        name,
					TaskID:      taskID,
					ValueSchema: valueSchema,
				}
				continue
			}
			args[i] = binding.XComArg{
				Kind:        kind,
				Name:        name,
				TaskID:      taskID,
				ValueSchema: valueSchema,
			}
		case "literal":
			fromDefault, err := optionalBool(m["from_default"])
			if err != nil {
				return nil, fmt.Errorf("arg_bindings[%d] (%q): %w", i, name, err)
			}
			args[i] = binding.LiteralArg{
				Kind:        kind,
				Name:        name,
				Value:       m["value"],
				ValueSchema: valueSchema,
				FromDefault: fromDefault,
			}
		}
	}
	return args, nil
}

func argValueSchema(raw any) (*genmodels.ArgValueSchema, error) {
	if raw == nil {
		return nil, nil
	}
	m, ok := raw.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("value_schema has unexpected wire shape %T", raw)
	}
	if len(m) == 0 {
		return nil, nil
	}
	schema := make(genmodels.ArgValueSchema, len(m))
	for k, v := range m {
		schema[k] = v
	}
	return &schema, nil
}

func optionalBool(raw any) (bool, error) {
	if raw == nil {
		return false, nil
	}
	b, ok := raw.(bool)
	if !ok {
		return false, fmt.Errorf("from_default has unexpected wire shape %T", raw)
	}
	return b, nil
}

// mapIndexPtr normalizes the supervisor's map_index into the optional form
// exposed on sdk.TaskInstance: nil for an unmapped task,
// otherwise a pointer to the index. The wire field is itself optional now, so an
// unmapped task arrives as either nil (key absent) or a pointer to the -1
// sentinel; both collapse to nil here.
func mapIndexPtr(mapIndex *int) *int {
	if mapIndex == nil || *mapIndex < 0 {
		return nil
	}
	idx := *mapIndex
	return &idx
}

// executeTask runs a task that is not an OperatorTask, handling success, failure, and panics, and
// returns the terminal body: genmodels.SucceedTask, TaskState, or RetryTask. Every task a bundle
// builds is an OperatorTask and goes through runLifecycle.
func executeTask(
	ctx context.Context,
	task bundle.Task,
	args []binding.Arg,
	timeout bundle.ExecutionTimeout,
	shouldRetry bool,
	logger *slog.Logger,
) (result any) {
	defer func() {
		if r := recover(); r != nil {
			result = failPanickedTask(r, shouldRetry, logger)
		}
	}()

	if err := task.Execute(ctx, logger, args, timeout); err != nil {
		// A skip is not a failure, so it is decided before should_retry is read.
		if errors.Is(err, sdk.SkipTask) {
			return skipTask(ctx, logger, err)
		}
		return failTaskWithError(ctx, logger, shouldRetry, err)
	}

	return succeedTask()
}

// skipTask logs why a task skips itself and returns the terminal body of a task that ends as
// skipped.
func skipTask(ctx context.Context, logger *slog.Logger, err error) genmodels.TaskState {
	logger.InfoContext(ctx, "Task skipped", "reason", err)
	return genmodels.TaskState{
		State:   genmodels.TaskStateStateSkipped,
		EndDate: genmodels.TimePtr(time.Now().UTC()),
	}
}

// failPanickedTask logs the value r that a task panicked with and returns the terminal body of the
// task: RetryTask when ti_context.should_retry is set, otherwise a FAILED TaskState. It is called
// from a deferred recover, so the stack it logs is that of the panic.
func failPanickedTask(r any, shouldRetry bool, logger *slog.Logger) any {
	stack := debug.Stack()
	if p, ok := r.(*taskPanic); ok {
		r, stack = p.value, p.stack
	}
	logger.Error("Recovered panic in task",
		"error", r,
		"stack", string(stack),
	)
	return failedBody(shouldRetry, validText(fmt.Sprintf("panic: %v", r)))
}

// succeedTask returns the terminal body of a task that succeeded. task_outlets / outlet_events must
// be sent as empty lists, not omitted: the supervisor's SucceedTask validation rejects a
// null/absent value ("Input should be a valid list"). A task that emits no asset events reports
// empty collections rather than None.
func succeedTask() genmodels.SucceedTask {
	return genmodels.SucceedTask{
		EndDate:      genmodels.Time(time.Now().UTC()),
		TaskOutlets:  &genmodels.TaskOutlets{},
		OutletEvents: &genmodels.OutletEvents{},
	}
}
