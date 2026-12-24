package pgx

import (
	"context"
	"errors"
	"fmt"
	"strconv"

	"github.com/jackc/pgx/v5/internal/connstring"
	"github.com/jackc/pgx/v5/internal/stmtcache"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
)

// ConnectOptions2 combines physical connection options with pgx execution and
// initialization settings. Nil pointers use the connection string or its defaults.
// Explicit values override the string, including zero cache capacities.
// Values are captured when a connection or adapter is created.
type ConnectOptions2 struct {
	pgconn.ConnectOptions2

	StatementCacheCapacity   *int
	DescriptionCacheCapacity *int
	DefaultQueryExecMode     *QueryExecMode
	Tracer                   QueryTracer

	// AfterConnect runs after the embedded pgconn.ConnectOptions2.AfterConnect
	// hook and pgx cache initialization. Returning an error closes the connection.
	AfterConnect func(context.Context, *Conn) error
}

// Copy returns independent input values. Tracer and callback implementations
// remain responsible for their own concurrent use.
func (o ConnectOptions2) Copy() ConnectOptions2 {
	o.ConnectOptions2 = o.ConnectOptions2.Copy()
	if o.StatementCacheCapacity != nil {
		v := *o.StatementCacheCapacity
		o.StatementCacheCapacity = &v
	}
	if o.DescriptionCacheCapacity != nil {
		v := *o.DescriptionCacheCapacity
		o.DescriptionCacheCapacity = &v
	}
	if o.DefaultQueryExecMode != nil {
		v := *o.DefaultQueryExecMode
		o.DefaultQueryExecMode = &v
	}
	return o
}

// Connect2 accepts the three execution settings described by [ParseConfig] in
// the connection string. Service files can only supply pgconn settings.
// Connect2 establishes a connection with fresh input resolution for each physical
// connection. See pgconn.Connect2. Use PgConn().ConnectionInfo() for destination
// diagnostics. Config returns captured inputs for reconnecting through Connect2;
// it is an inspection snapshot and cannot be used with legacy constructors.
//
// No changes are planned, but this API is not yet covered by semantic version
// guarantees, to allow for improvements that require breaking changes.
func Connect2(ctx context.Context, connString string, opts ConnectOptions2) (c *Conn, err error) {
	opts = opts.Copy()
	// Leave both parse-origin flags unset so neither this snapshot nor its
	// embedded pgconn.Config can be used with legacy constructors.
	config := &ConnConfig{Connect2String: connString, Connect2Options: &opts, Tracer: opts.Tracer}
	if t, ok := opts.Tracer.(ConnectTracer); ok {
		ctx = t.TraceConnectStart(ctx, TraceConnectStartData{ConnConfig: config.Copy()})
		defer func() {
			t.TraceConnectEnd(ctx, TraceConnectEndData{Conn: c, Err: err})
		}()
	}
	if err = ctx.Err(); err != nil {
		return nil, err
	}
	for _, n := range []*int{opts.StatementCacheCapacity, opts.DescriptionCacheCapacity} {
		if n != nil && *n < 0 {
			return nil, errors.New("negative cache capacity")
		}
	}
	if opts.DefaultQueryExecMode != nil && (*opts.DefaultQueryExecMode < QueryExecModeCacheStatement || *opts.DefaultQueryExecMode > QueryExecModeSimpleProtocol) {
		return nil, errors.New("invalid query execution mode")
	}
	physicalString, err := config.extractExecutionSettings()
	if err != nil {
		return nil, &pgconn.ConnectionError{Phase: "input", Err: err}
	}
	c = &Conn{
		config:             config,
		typeMap:            pgtype.NewMap(),
		queryTracer:        opts.Tracer,
		preparedStatements: make(map[string]*pgconn.StatementDescription),
		doneChan:           make(chan struct{}),
		closedChan:         make(chan error),
		wbuf:               make([]byte, 0, 1024),
	}
	// Install notification delivery before connecting so setup hooks cannot
	// consume notifications before pgx starts buffering them. Keep the captured
	// input options unchanged, and preserve an explicit application handler.
	physicalOptions := opts.ConnectOptions2
	var setupSource *pgconn.PgConn
	if physicalOptions.OnNotification == nil {
		physicalOptions.OnNotification = func(src *pgconn.PgConn, n *pgconn.Notification) {
			// Attempts run sequentially. Discard a rejected session's queue
			// when the next session starts sending notifications.
			if c.pgConn == nil && setupSource != src {
				c.notifications = nil
				setupSource = src
			}
			c.bufferNotifications(src, n)
		}
	}
	low, err := pgconn.Connect2(ctx, physicalString, physicalOptions)
	if err != nil {
		return nil, err
	}
	// The selected session may have sent no notifications at all.
	if setupSource != low {
		c.notifications = nil
	}
	setupSource = nil
	defer func() {
		if err != nil {
			low.Close(ctx)
		}
	}()
	if err = ctx.Err(); err != nil {
		return nil, err
	}
	c.pgConn = low
	if t, ok := opts.Tracer.(BatchTracer); ok {
		c.batchTracer = t
	}
	if t, ok := opts.Tracer.(CopyFromTracer); ok {
		c.copyFromTracer = t
	}
	if t, ok := opts.Tracer.(PrepareTracer); ok {
		c.prepareTracer = t
	}
	if config.StatementCacheCapacity > 0 {
		c.statementCache = stmtcache.NewLRUCache(config.StatementCacheCapacity)
	}
	if config.DescriptionCacheCapacity > 0 {
		c.descriptionCache = stmtcache.NewLRUCache(config.DescriptionCacheCapacity)
	}
	if opts.AfterConnect != nil {
		if err = opts.AfterConnect(ctx, c); err != nil {
			return nil, err
		}
	}
	if err = ctx.Err(); err != nil {
		return nil, err
	}
	if low.IsClosed() || low.IsBusy() {
		return nil, errors.New("AfterConnect left connection closed or busy")
	}
	return c, nil
}

// extractExecutionSettings leaves the original inputs intact for Config and tracing.
func (cc *ConnConfig) extractExecutionSettings() (string, error) {
	opts := cc.Connect2Options
	settings, remaining, err := connstring.Extract(cc.Connect2String, []string{
		"statement_cache_capacity", "description_cache_capacity", "default_query_exec_mode",
	}, opts.ConnStringAllowedKeys)
	if err != nil {
		return "", err
	}

	for _, cache := range []struct {
		key           string
		dst, override *int
	}{
		{"statement_cache_capacity", &cc.StatementCacheCapacity, opts.StatementCacheCapacity},
		{"description_cache_capacity", &cc.DescriptionCacheCapacity, opts.DescriptionCacheCapacity},
	} {
		*cache.dst = 512
		if value, ok := settings[cache.key]; ok {
			n, err := strconv.ParseInt(value, 10, 32)
			if err != nil || n < 0 {
				return "", fmt.Errorf("invalid %s", cache.key)
			}
			*cache.dst = int(n)
		}
		if cache.override != nil {
			*cache.dst = *cache.override
		}
	}
	cc.DefaultQueryExecMode = QueryExecModeCacheStatement
	if value, ok := settings["default_query_exec_mode"]; ok {
		mode, ok := parseQueryExecMode(value)
		if !ok {
			return "", errors.New("invalid default_query_exec_mode")
		}
		cc.DefaultQueryExecMode = mode
	}
	if opts.DefaultQueryExecMode != nil {
		cc.DefaultQueryExecMode = *opts.DefaultQueryExecMode
	}
	return remaining, nil
}
