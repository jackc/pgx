// Package tracelog provides a tracer that acts as a traditional logger.
package tracelog

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// LogLevel represents the pgx logging level. See LogLevel* constants for
// possible values.
type LogLevel int

// The values for log levels are chosen such that the zero value means that no
// log level was specified.
const (
	LogLevelTrace = LogLevel(6)
	LogLevelDebug = LogLevel(5)
	LogLevelInfo  = LogLevel(4)
	LogLevelWarn  = LogLevel(3)
	LogLevelError = LogLevel(2)
	LogLevelNone  = LogLevel(1)
)

func (ll LogLevel) String() string {
	switch ll {
	case LogLevelTrace:
		return "trace"
	case LogLevelDebug:
		return "debug"
	case LogLevelInfo:
		return "info"
	case LogLevelWarn:
		return "warn"
	case LogLevelError:
		return "error"
	case LogLevelNone:
		return "none"
	default:
		return fmt.Sprintf("invalid level %d", ll)
	}
}

// Logger is the interface used to get log output from pgx.
type Logger interface {
	// Log a message at the given level with data key/value pairs. data may be nil.
	Log(ctx context.Context, level LogLevel, msg string, data map[string]any)
}

// LoggerFunc is a wrapper around a function to satisfy the pgx.Logger interface
type LoggerFunc func(ctx context.Context, level LogLevel, msg string, data map[string]any)

// Log delegates the logging request to the wrapped function
func (f LoggerFunc) Log(ctx context.Context, level LogLevel, msg string, data map[string]any) {
	f(ctx, level, msg, data)
}

// LogLevelFromString converts log level string to constant
//
// Valid levels:
//
//	trace
//	debug
//	info
//	warn
//	error
//	none
func LogLevelFromString(s string) (LogLevel, error) {
	switch s {
	case "trace":
		return LogLevelTrace, nil
	case "debug":
		return LogLevelDebug, nil
	case "info":
		return LogLevelInfo, nil
	case "warn":
		return LogLevelWarn, nil
	case "error":
		return LogLevelError, nil
	case "none":
		return LogLevelNone, nil
	default:
		return 0, errors.New("invalid log level")
	}
}

const defaultMaxLogArgsLen = 64

func logQueryArgs(args []any, maxLen int) []any {
	if maxLen <= 0 {
		maxLen = defaultMaxLogArgsLen
	}

	logArgs := make([]any, 0, len(args))

	for _, a := range args {
		switch v := a.(type) {
		case []byte:
			a = truncateBytes(v, maxLen)
		case string:
			a = truncateString(v, maxLen)
		}
		logArgs = append(logArgs, a)
	}

	return logArgs
}

func truncationNote(omittedBytes int) string {
	return fmt.Sprintf(" (truncated %d bytes)", omittedBytes)
}

// truncateString returns the longest prefix of s that is at most maxLen bytes and ends on a UTF-8 character boundary,
// followed by a note of how many bytes were omitted. s is returned whole if it fits in maxLen bytes or if truncating it
// would not make it shorter.
func truncateString(s string, maxLen int) string {
	if len(s) <= maxLen {
		return s
	}

	n := 0
	for n < maxLen {
		_, width := utf8.DecodeRuneInString(s[n:])
		if n+width > maxLen {
			break
		}
		n += width
	}

	note := truncationNote(len(s) - n)
	if n+len(note) >= len(s) {
		return s
	}
	return s[:n] + note
}

// truncateBytes returns the hex encoding of the first maxLen bytes of b, followed by a note of how many bytes were
// omitted. All of b is encoded if it fits in maxLen bytes or if truncating it would not make the result shorter.
func truncateBytes(b []byte, maxLen int) string {
	if len(b) <= maxLen {
		return hex.EncodeToString(b)
	}

	note := truncationNote(len(b) - maxLen)
	if hex.EncodedLen(maxLen)+len(note) >= hex.EncodedLen(len(b)) {
		return hex.EncodeToString(b)
	}
	return hex.EncodeToString(b[:maxLen]) + note
}

// TraceLogConfig holds the configuration for key names and query argument logging.
type TraceLogConfig struct {
	TimeKey string

	// MaxLogArgsLen is how many bytes of a string or []byte query argument are logged. A longer argument is cut to at
	// most this many bytes, on a UTF-8 character boundary for a string, and followed by a note of how many bytes were
	// omitted. An argument is logged whole if cutting it would not make it shorter. []byte arguments are logged as hex,
	// so MaxLogArgsLen bytes take twice as many characters. Zero or negative means the default of 64.
	MaxLogArgsLen int

	DisableQueryTracer         bool
	DisableRenderedQueryTracer bool
	DisableBatchTracer         bool
	DisableCopyFromTracer      bool
	DisablePrepareTracer       bool
	DisableConnectTracer       bool
	DisablePoolAcquireTracer   bool
	DisablePoolReleaseTracer   bool
}

// DefaultTraceLogConfig returns the default configuration for TraceLog
func DefaultTraceLogConfig() *TraceLogConfig {
	return &TraceLogConfig{
		TimeKey:       "time",
		MaxLogArgsLen: defaultMaxLogArgsLen,
	}
}

// TraceLog implements pgx.QueryTracer, pgx.RenderedQueryTracer, pgx.BatchTracer, pgx.ConnectTracer, pgx.CopyFromTracer, pgxpool.AcquireTracer,
// and pgxpool.ReleaseTracer. Logger and LogLevel are required. Config will be automatically initialized on the
// first use if nil. QuerySuccessLogLevel optionally changes the level at which successful queries are logged.
type TraceLog struct {
	Logger   Logger
	LogLevel LogLevel

	// QuerySuccessLogLevel is the level at which a successfully completed query is logged: all the "Query" message, the "RenderedQuery" message
	// and the "BatchQuery" message logged for each query in a batch. Defaults to LogLevelInfo if unset (the zero
	// value). LogLevelNone disables logging of successful queries. As with any other message, the query is logged
	// only if LogLevel is at least QuerySuccessLogLevel. Failed queries are always logged at LogLevelError, and the
	// levels of all other messages are unaffected.
	QuerySuccessLogLevel LogLevel

	Config           *TraceLogConfig
	ensureConfigOnce sync.Once
}

// querySuccessLogLevel returns the level at which a successful query should be logged and whether it should be
// logged at all.
func (tl *TraceLog) querySuccessLogLevel() (LogLevel, bool) {
	lvl := tl.QuerySuccessLogLevel
	if lvl == 0 {
		lvl = LogLevelInfo
	}
	// LogLevelNone, or an invalid level below it, means do not log. shouldLog alone would admit it.
	if lvl <= LogLevelNone {
		return 0, false
	}
	return lvl, tl.shouldLog(lvl)
}

// ensureConfig initializes the Config field with default values if it is nil.
func (tl *TraceLog) ensureConfig() {
	tl.ensureConfigOnce.Do(
		func() {
			if tl.Config == nil {
				tl.Config = DefaultTraceLogConfig()
			}
		},
	)
}

type ctxKey int

const (
	_ ctxKey = iota
	tracelogQueryCtxKey
	tracelogBatchCtxKey
	tracelogCopyFromCtxKey
	tracelogConnectCtxKey
	tracelogPrepareCtxKey
	tracelogAcquireCtxKey
	tracelogRenderedQueryCtxKey
)

type traceQueryData struct {
	startTime time.Time
	sql       string
	args      []any
}

func (tl *TraceLog) TraceQueryStart(ctx context.Context, conn *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	tl.ensureConfig()

	if tl.Config.DisableQueryTracer {
		return ctx
	}

	return context.WithValue(ctx, tracelogQueryCtxKey, &traceQueryData{
		startTime: time.Now(),
		sql:       data.SQL,
		args:      data.Args,
	})
}

func (tl *TraceLog) TraceQueryEnd(ctx context.Context, conn *pgx.Conn, data pgx.TraceQueryEndData) {
	tl.ensureConfig()

	if tl.Config.DisableQueryTracer {
		return
	}

	queryData := ctx.Value(tracelogQueryCtxKey).(*traceQueryData)

	endTime := time.Now()
	interval := endTime.Sub(queryData.startTime)

	if data.Err != nil {
		if tl.shouldLog(LogLevelError) {
			tl.log(ctx, conn, LogLevelError, "Query", map[string]any{"sql": queryData.sql, "args": logQueryArgs(queryData.args, tl.Config.MaxLogArgsLen), "err": data.Err, tl.Config.TimeKey: interval})
		}
		return
	}

	if lvl, ok := tl.querySuccessLogLevel(); ok {
		tl.log(ctx, conn, lvl, "Query", map[string]any{"sql": queryData.sql, "args": logQueryArgs(queryData.args, tl.Config.MaxLogArgsLen), tl.Config.TimeKey: interval, "commandTag": data.CommandTag.String()})
	}
}

type traceRenderedQueryData struct {
	startTime time.Time
	sql       string
	args      []any
}

func (tl *TraceLog) TraceRenderedQueryStart(ctx context.Context, conn *pgx.Conn, data pgx.TraceRenderedQueryStartData) context.Context {
	tl.ensureConfig()

	if tl.Config.DisableRenderedQueryTracer {
		return ctx
	}

	return context.WithValue(ctx, tracelogRenderedQueryCtxKey, &traceRenderedQueryData{
		startTime: time.Now(),
		sql:       data.SQL,
		args:      data.Args,
	})
}

func (tl *TraceLog) TraceRenderedQueryEnd(ctx context.Context, conn *pgx.Conn, data pgx.TraceRenderedQueryEndData) {
	tl.ensureConfig()

	if tl.Config.DisableRenderedQueryTracer {
		return
	}

	queryData := ctx.Value(tracelogRenderedQueryCtxKey).(*traceRenderedQueryData)

	endTime := time.Now()
	interval := endTime.Sub(queryData.startTime)

	if data.Err != nil {
		if tl.shouldLog(LogLevelError) {
			tl.log(ctx, conn, LogLevelError, "RenderedQuery", map[string]any{"sql": queryData.sql, "args": logQueryArgs(queryData.args, tl.Config.MaxLogArgsLen), "err": data.Err, tl.Config.TimeKey: interval})
		}
		return
	}

	if lvl, ok := tl.querySuccessLogLevel(); ok {
		tl.log(ctx, conn, lvl, "RenderedQuery", map[string]any{"sql": queryData.sql, "args": logQueryArgs(queryData.args, tl.Config.MaxLogArgsLen), tl.Config.TimeKey: interval, "commandTag": data.CommandTag.String()})
	}
}

type traceBatchData struct {
	startTime time.Time
}

func (tl *TraceLog) TraceBatchStart(ctx context.Context, conn *pgx.Conn, data pgx.TraceBatchStartData) context.Context {
	tl.ensureConfig()

	if tl.Config.DisableBatchTracer {
		return ctx
	}

	return context.WithValue(ctx, tracelogBatchCtxKey, &traceBatchData{
		startTime: time.Now(),
	})
}

func (tl *TraceLog) TraceBatchQuery(ctx context.Context, conn *pgx.Conn, data pgx.TraceBatchQueryData) {
	tl.ensureConfig()

	if tl.Config.DisableBatchTracer {
		return
	}

	// ReadStartTime is when pgx began reading this query's result, not when SendBatch was called, so this interval
	// measures this query's own result consumption rather than its position in the batch.
	var interval time.Duration
	if !data.ReadStartTime.IsZero() {
		interval = time.Since(data.ReadStartTime)
	}

	if data.Err != nil {
		if tl.shouldLog(LogLevelError) {
			tl.log(ctx, conn, LogLevelError, "BatchQuery", map[string]any{"sql": data.SQL, "args": logQueryArgs(data.Args, tl.Config.MaxLogArgsLen), "err": data.Err, tl.Config.TimeKey: interval})
		}
		return
	}

	if lvl, ok := tl.querySuccessLogLevel(); ok {
		tl.log(ctx, conn, lvl, "BatchQuery", map[string]any{"sql": data.SQL, "args": logQueryArgs(data.Args, tl.Config.MaxLogArgsLen), tl.Config.TimeKey: interval, "commandTag": data.CommandTag.String()})
	}
}

func (tl *TraceLog) TraceBatchEnd(ctx context.Context, conn *pgx.Conn, data pgx.TraceBatchEndData) {
	tl.ensureConfig()

	if tl.Config.DisableBatchTracer {
		return
	}

	queryData := ctx.Value(tracelogBatchCtxKey).(*traceBatchData)

	endTime := time.Now()
	interval := endTime.Sub(queryData.startTime)

	if data.Err != nil {
		if tl.shouldLog(LogLevelError) {
			tl.log(ctx, conn, LogLevelError, "BatchClose", map[string]any{"err": data.Err, tl.Config.TimeKey: interval})
		}
		return
	}

	if tl.shouldLog(LogLevelInfo) {
		tl.log(ctx, conn, LogLevelInfo, "BatchClose", map[string]any{tl.Config.TimeKey: interval})
	}
}

type traceCopyFromData struct {
	startTime   time.Time
	TableName   pgx.Identifier
	ColumnNames []string
}

func (tl *TraceLog) TraceCopyFromStart(ctx context.Context, conn *pgx.Conn, data pgx.TraceCopyFromStartData) context.Context {
	tl.ensureConfig()

	if tl.Config.DisableCopyFromTracer {
		return ctx
	}

	return context.WithValue(ctx, tracelogCopyFromCtxKey, &traceCopyFromData{
		startTime:   time.Now(),
		TableName:   data.TableName,
		ColumnNames: data.ColumnNames,
	})
}

func (tl *TraceLog) TraceCopyFromEnd(ctx context.Context, conn *pgx.Conn, data pgx.TraceCopyFromEndData) {
	tl.ensureConfig()

	if tl.Config.DisableCopyFromTracer {
		return
	}

	copyFromData := ctx.Value(tracelogCopyFromCtxKey).(*traceCopyFromData)

	endTime := time.Now()
	interval := endTime.Sub(copyFromData.startTime)

	if data.Err != nil {
		if tl.shouldLog(LogLevelError) {
			tl.log(ctx, conn, LogLevelError, "CopyFrom", map[string]any{"tableName": copyFromData.TableName, "columnNames": copyFromData.ColumnNames, "err": data.Err, tl.Config.TimeKey: interval})
		}
		return
	}

	if tl.shouldLog(LogLevelInfo) {
		tl.log(ctx, conn, LogLevelInfo, "CopyFrom", map[string]any{"tableName": copyFromData.TableName, "columnNames": copyFromData.ColumnNames, "err": data.Err, tl.Config.TimeKey: interval, "rowCount": data.CommandTag.RowsAffected()})
	}
}

type traceConnectData struct {
	startTime  time.Time
	connConfig *pgx.ConnConfig
}

func (tl *TraceLog) TraceConnectStart(ctx context.Context, data pgx.TraceConnectStartData) context.Context {
	tl.ensureConfig()

	if tl.Config.DisableConnectTracer {
		return ctx
	}

	return context.WithValue(ctx, tracelogConnectCtxKey, &traceConnectData{
		startTime:  time.Now(),
		connConfig: data.ConnConfig,
	})
}

func (tl *TraceLog) TraceConnectEnd(ctx context.Context, data pgx.TraceConnectEndData) {
	tl.ensureConfig()

	if tl.Config.DisableConnectTracer {
		return
	}

	connectData := ctx.Value(tracelogConnectCtxKey).(*traceConnectData)

	endTime := time.Now()
	interval := endTime.Sub(connectData.startTime)

	if connectData.connConfig.Connect2Options != nil {
		fields := map[string]any{tl.Config.TimeKey: interval}
		level := LogLevelInfo
		if data.Err != nil {
			level = LogLevelError
			fields["err"] = data.Err
		}
		var info pgconn.ConnectionInfo
		if data.Conn != nil {
			info = data.Conn.PgConn().ConnectionInfo()
		} else {
			var ce *pgconn.ConnectionError
			if errors.As(data.Err, &ce) {
				info = ce.Info
			}
		}
		if info.Address != "" {
			fields["host"] = info.Host
			fields["port"] = info.Port
			fields["database"] = info.Database
			fields["address"] = info.Address
		}
		if tl.shouldLog(level) {
			tl.Logger.Log(ctx, level, "Connect", fields)
		}
		return
	}

	if data.Err != nil {
		if tl.shouldLog(LogLevelError) {
			tl.Logger.Log(ctx, LogLevelError, "Connect", map[string]any{
				"host":            connectData.connConfig.Host,
				"port":            connectData.connConfig.Port,
				"database":        connectData.connConfig.Database,
				tl.Config.TimeKey: interval,
				"err":             data.Err,
			})
		}
		return
	}

	if data.Conn != nil {
		if tl.shouldLog(LogLevelInfo) {
			tl.log(ctx, data.Conn, LogLevelInfo, "Connect", map[string]any{
				"host":            connectData.connConfig.Host,
				"port":            connectData.connConfig.Port,
				"database":        connectData.connConfig.Database,
				tl.Config.TimeKey: interval,
			})
		}
	}
}

type tracePrepareData struct {
	startTime time.Time
	name      string
	sql       string
}

func (tl *TraceLog) TracePrepareStart(ctx context.Context, _ *pgx.Conn, data pgx.TracePrepareStartData) context.Context {
	tl.ensureConfig()

	if tl.Config.DisablePrepareTracer {
		return ctx
	}

	return context.WithValue(ctx, tracelogPrepareCtxKey, &tracePrepareData{
		startTime: time.Now(),
		name:      data.Name,
		sql:       data.SQL,
	})
}

func (tl *TraceLog) TracePrepareEnd(ctx context.Context, conn *pgx.Conn, data pgx.TracePrepareEndData) {
	tl.ensureConfig()

	if tl.Config.DisablePrepareTracer {
		return
	}

	prepareData := ctx.Value(tracelogPrepareCtxKey).(*tracePrepareData)

	endTime := time.Now()
	interval := endTime.Sub(prepareData.startTime)

	if data.Err != nil {
		if tl.shouldLog(LogLevelError) {
			tl.log(ctx, conn, LogLevelError, "Prepare", map[string]any{"name": prepareData.name, "sql": prepareData.sql, "err": data.Err, tl.Config.TimeKey: interval})
		}
		return
	}

	if tl.shouldLog(LogLevelInfo) {
		tl.log(ctx, conn, LogLevelInfo, "Prepare", map[string]any{"name": prepareData.name, "sql": prepareData.sql, tl.Config.TimeKey: interval, "alreadyPrepared": data.AlreadyPrepared})
	}
}

type traceAcquireData struct {
	startTime time.Time
}

func (tl *TraceLog) TraceAcquireStart(ctx context.Context, _ *pgxpool.Pool, _ pgxpool.TraceAcquireStartData) context.Context {
	tl.ensureConfig()

	if tl.Config.DisablePoolAcquireTracer {
		return ctx
	}

	return context.WithValue(ctx, tracelogAcquireCtxKey, &traceAcquireData{
		startTime: time.Now(),
	})
}

func (tl *TraceLog) TraceAcquireEnd(ctx context.Context, _ *pgxpool.Pool, data pgxpool.TraceAcquireEndData) {
	tl.ensureConfig()

	if tl.Config.DisablePoolAcquireTracer {
		return
	}

	acquireData := ctx.Value(tracelogAcquireCtxKey).(*traceAcquireData)

	endTime := time.Now()
	interval := endTime.Sub(acquireData.startTime)

	if data.Err != nil {
		if tl.shouldLog(LogLevelError) {
			tl.Logger.Log(ctx, LogLevelError, "Acquire", map[string]any{"err": data.Err, tl.Config.TimeKey: interval})
		}
		return
	}

	if data.Conn != nil {
		if tl.shouldLog(LogLevelDebug) {
			tl.log(ctx, data.Conn, LogLevelDebug, "Acquire", map[string]any{tl.Config.TimeKey: interval})
		}
	}
}

func (tl *TraceLog) TraceRelease(_ *pgxpool.Pool, data pgxpool.TraceReleaseData) {
	tl.ensureConfig()

	if tl.Config.DisablePoolReleaseTracer {
		return
	}

	if tl.shouldLog(LogLevelDebug) {
		// there is no context on the TraceRelease callback
		tl.log(context.Background(), data.Conn, LogLevelDebug, "Release", map[string]any{})
	}
}

func (tl *TraceLog) shouldLog(lvl LogLevel) bool {
	return tl.LogLevel >= lvl
}

func (tl *TraceLog) log(ctx context.Context, conn *pgx.Conn, lvl LogLevel, msg string, data map[string]any) {
	if data == nil {
		data = map[string]any{}
	}

	pgConn := conn.PgConn()
	if pgConn != nil {
		pid := pgConn.PID()
		if pid != 0 {
			data["pid"] = pid
		}
	}

	tl.Logger.Log(ctx, lvl, msg, data)
}
