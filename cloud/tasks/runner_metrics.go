package tasks

import (
	"bytes"
	"context"
	"runtime/pprof"
	"sync"
	"time"

	"github.com/ydb-platform/nbs/cloud/tasks/common"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	"github.com/ydb-platform/nbs/cloud/tasks/logging"
	"github.com/ydb-platform/nbs/cloud/tasks/metrics"
	"github.com/ydb-platform/nbs/cloud/tasks/storage"
)

////////////////////////////////////////////////////////////////////////////////

const (
	checkTaskHangingPeriod = 15 * time.Second
)

////////////////////////////////////////////////////////////////////////////////

const (
	// To limit printing frequency.
	stackTracesPrintingCooldown = 10 * time.Minute
)

var stackTracesPrintedAtMutex sync.Mutex
var stackTracesPrintedAt time.Time

func printStackTraces() string {
	stackTracesPrintedAtMutex.Lock()
	defer stackTracesPrintedAtMutex.Unlock()

	if time.Since(stackTracesPrintedAt) < stackTracesPrintingCooldown {
		return "printing throttled"
	}

	var stackTraces bytes.Buffer
	_ = pprof.Lookup("goroutine").WriteTo(&stackTraces, 1)
	stackTracesPrintedAt = time.Now()

	return stackTraces.String()
}

////////////////////////////////////////////////////////////////////////////////

var taskDelayBuckets = metrics.NewDurationBuckets(
	time.Millisecond, 10*time.Millisecond, 100*time.Millisecond,
	time.Second, 2*time.Second, 5*time.Second, 10*time.Second, 15*time.Second,
	30*time.Second, 60*time.Second, 90*time.Second, 120*time.Second,
	150*time.Second, 180*time.Second, 210*time.Second, 240*time.Second,
	270*time.Second, 300*time.Second, 600*time.Second,
)

type runnerMetrics interface {
	OnExecutionStarted(execCtx ExecutionContext)
	OnInitialRunStarted(state storage.TaskState, startedAt time.Time)
	OnExecutionStopped()
	OnExecutionError(err error)
	OnExecutionErrorIgnoreSilence(err error)
	OnError(err error)
}

////////////////////////////////////////////////////////////////////////////////

type taskMetrics struct {
	publicErrorsCounter          metrics.Counter
	wrongGenerationErrorsCounter metrics.Counter
	retriableErrorsCounter       metrics.Counter
	nonRetriableErrorsCounter    metrics.Counter
	nonCancellableErrorsCounter  metrics.Counter
	panicCounter                 metrics.Counter
	isTaskHanging                bool
	inflightTasksGauge           metrics.Gauge
	taskID                       string
	taskType                     string
}

////////////////////////////////////////////////////////////////////////////////

type runnerMetricsImpl struct {
	registry               metrics.Registry
	exceptHangingTaskTypes []string
	taskMetrics            *taskMetrics
	taskMetricsMutex       sync.Mutex
	onExecutionStopped     func()
	logger                 logging.Logger
}

func (m *runnerMetricsImpl) OnExecutionStarted(execCtx ExecutionContext) {
	m.taskMetricsMutex.Lock()
	defer m.taskMetricsMutex.Unlock()

	subRegistry := m.registry.WithTags(map[string]string{
		"type": execCtx.GetTaskType(),
	})

	m.taskMetrics = &taskMetrics{
		publicErrorsCounter:          subRegistry.Counter("errors/public"),
		panicCounter:                 subRegistry.Counter("errors/panic"),
		wrongGenerationErrorsCounter: subRegistry.Counter("errors/wrongGeneration"),
		retriableErrorsCounter:       subRegistry.Counter("errors/retriable"),
		nonRetriableErrorsCounter:    subRegistry.Counter("errors/nonRetriable"),
		nonCancellableErrorsCounter:  subRegistry.Counter("errors/nonCancellable"),
		inflightTasksGauge:           subRegistry.Gauge("inflightTasks"),
		taskID:                       execCtx.GetTaskID(),
		taskType:                     execCtx.GetTaskType(),
	}

	ctx, cancel := context.WithCancel(context.Background())
	m.onExecutionStopped = cancel

	// Should not report some tasks as hanging (NBS-4341).
	if !common.Find(m.exceptHangingTaskTypes, execCtx.GetTaskType()) {
		go func() {
			for {
				select {
				case <-ctx.Done():
					return
				case <-time.After(checkTaskHangingPeriod):
				}
				m.setTaskHanging(ctx, execCtx.IsHanging())
			}

		}()
		m.setTaskHangingImpl(execCtx.IsHanging())
	}

	m.taskMetrics.inflightTasksGauge.Add(1)
}

func (m *runnerMetricsImpl) OnInitialRunStarted(
	state storage.TaskState,
	startedAt time.Time,
) {

	registry := m.registry.WithTags(map[string]string{"type": state.TaskType})
	registry.DurationHistogram("initialRun/plannedDelay", taskDelayBuckets).
		RecordDuration(state.AvailableAt.Sub(state.ReceivedAt))
	registry.DurationHistogram("initialRun/queueDelay", taskDelayBuckets).
		RecordDuration(startedAt.Sub(state.AvailableAt))
	registry.DurationHistogram("initialRun/actualDelay", taskDelayBuckets).
		RecordDuration(startedAt.Sub(state.ReceivedAt))
}

func (m *runnerMetricsImpl) OnExecutionStopped() {
	m.taskMetricsMutex.Lock()
	defer m.taskMetricsMutex.Unlock()

	if m.taskMetrics == nil {
		// Nothing to do.
		return
	}

	m.setTaskHangingImpl(false)
	m.taskMetrics.inflightTasksGauge.Add(-1)

	m.taskMetrics = nil
	m.onExecutionStopped()
}

func (m *runnerMetricsImpl) OnExecutionError(err error) {
	ignoreSilence := false
	m.onExecutionError(err, ignoreSilence)
}

func (m *runnerMetricsImpl) OnExecutionErrorIgnoreSilence(err error) {
	ignoreSilence := true
	m.onExecutionError(err, ignoreSilence)
}

func (m *runnerMetricsImpl) OnError(err error) {
	m.taskMetricsMutex.Lock()
	defer m.taskMetricsMutex.Unlock()

	if errors.Is(err, errors.NewWrongGenerationError()) {
		if m.taskMetrics != nil {
			m.taskMetrics.wrongGenerationErrorsCounter.Inc()
		}
	}
}

////////////////////////////////////////////////////////////////////////////////

func (m *runnerMetricsImpl) onExecutionError(err error, ignoreSilence bool) {
	m.taskMetricsMutex.Lock()
	defer m.taskMetricsMutex.Unlock()

	if errors.IsPublic(err) {
		m.taskMetrics.publicErrorsCounter.Inc()
	} else if errors.IsPanicError(err) {
		m.taskMetrics.panicCounter.Inc()
	} else if errors.Is(err, errors.NewWrongGenerationError()) {
		m.taskMetrics.wrongGenerationErrorsCounter.Inc()
	} else if errors.Is(err, errors.NewInterruptExecutionError()) {
		// InterruptExecutionError is not a failure.
	} else if errors.Is(err, errors.NewEmptyNonCancellableError()) {
		m.taskMetrics.nonCancellableErrorsCounter.Inc()
	} else if errors.Is(err, errors.NewEmptyNonRetriableError()) {
		e := errors.NewEmptyNonRetriableError()
		errors.As(err, &e)

		if ignoreSilence || !e.Silent {
			m.taskMetrics.nonRetriableErrorsCounter.Inc()
		}
	} else if errors.Is(err, errors.NewEmptyRetriableError()) {
		m.taskMetrics.retriableErrorsCounter.Inc()
	} else if errors.Is(err, errors.NewEmptyDetailedError()) {
		e := errors.NewEmptyDetailedError()
		errors.As(err, &e)

		if ignoreSilence || !e.Silent {
			m.taskMetrics.nonRetriableErrorsCounter.Inc()
		}
	} else {
		// All other execution errors should be interpreted as non retriable.
		m.taskMetrics.nonRetriableErrorsCounter.Inc()
	}
}

func (m *runnerMetricsImpl) setTaskHangingImpl(value bool) {
	prevValue := m.taskMetrics.isTaskHanging
	m.taskMetrics.isTaskHanging = value

	switch {
	case !prevValue && value:
		if m.logger != nil {
			m.logger.Fmt().Infof(
				"Task %v with id %v is hanging, stack traces %v",
				m.taskMetrics.taskType,
				m.taskMetrics.taskID,
				printStackTraces(),
			)
		}
	}
}

func (m *runnerMetricsImpl) setTaskHanging(ctx context.Context, value bool) {
	m.taskMetricsMutex.Lock()
	defer m.taskMetricsMutex.Unlock()

	if ctx.Err() != nil {
		return
	}

	m.setTaskHangingImpl(value)
}

////////////////////////////////////////////////////////////////////////////////

func newRunnerMetrics(
	ctx context.Context,
	registry metrics.Registry,
	exceptHangingTaskTypes []string,
) *runnerMetricsImpl {

	return &runnerMetricsImpl{
		registry:               registry,
		exceptHangingTaskTypes: exceptHangingTaskTypes,
		onExecutionStopped:     func() {},
		logger:                 logging.GetLogger(ctx),
	}
}
