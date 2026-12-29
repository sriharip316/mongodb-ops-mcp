// Package audit writes one row to agent_cmdb.mcp_audit_log for every tool
// call, including blocked and invalid ones (SPEC.md §6.3). Delivery is
// best-effort: a bounded queue, a bounded insert, and no way for a failure
// to change a tool result.
package audit

import (
	"context"
	"database/sql"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/sriharip316/mongodb-ops-mcp/internal/metrics"
)

// Column widths of mcp_audit_log. Values are cut to them so an oversized
// input cannot fail the insert.
const (
	MaxAlertID    = 128
	MaxServerName = 255
	MaxToolName   = 64
	MaxErrorCode  = 64
)

// insertQuery is a plain INSERT: the mcp_ops account holds INSERT alone on
// the audit table, so anything that needs UPDATE, such as ON DUPLICATE KEY
// UPDATE, is rejected. executed_at is converted from epoch seconds inside
// MariaDB so that the timestamp does not depend on the session time zone.
const insertQuery = `INSERT INTO agent_cmdb.mcp_audit_log
    (invocation_id, executed_at, alert_id, server_name, tool_name, params_json, status, error_code, duration_ms)
VALUES (?, FROM_UNIXTIME(?), ?, ?, ?, ?, ?, ?, ?)`

// Record is one audit row.
type Record struct {
	InvocationID string
	ExecutedAt   time.Time
	AlertID      string // empty when absent
	ServerName   string
	ToolName     string
	// ParamsJSON is the tool input exactly as validated. It never holds
	// credentials.
	ParamsJSON string
	Status     string // "ok", "error" or "blocked"
	ErrorCode  string // empty when none
	DurationMS int64
}

// Writer delivers audit records asynchronously.
type Writer struct {
	db      *sql.DB
	timeout time.Duration
	metrics *metrics.Registry
	logger  *slog.Logger

	queue chan Record

	sendMu sync.RWMutex // keeps Enqueue off a closed queue
	closed bool
	wg     sync.WaitGroup

	dropped atomic.Uint64
}

// NewWriter returns a writer that is not running yet; call Start.
func NewWriter(db *sql.DB, queueSize int, timeout time.Duration, m *metrics.Registry, logger *slog.Logger) *Writer {
	if logger == nil {
		logger = slog.Default()
	}
	return &Writer{
		db:      db,
		timeout: timeout,
		metrics: m,
		logger:  logger,
		queue:   make(chan Record, queueSize),
	}
}

// Start launches the single writer goroutine.
func (w *Writer) Start() {
	w.wg.Add(1)
	go w.run()
}

// Enqueue hands a record to the writer. It never blocks and never fails.
// When the queue is full the oldest pending record is dropped and counted.
func (w *Writer) Enqueue(rec Record) {
	w.sendMu.RLock()
	defer w.sendMu.RUnlock()
	if w.closed {
		w.drop()
		return
	}
	for {
		select {
		case w.queue <- rec:
			w.metrics.AddAuditDepth(1)
			return
		default:
		}
		// Full: make room by dropping the oldest pending record.
		select {
		case <-w.queue:
			w.metrics.AddAuditDepth(-1)
			w.drop()
		default:
			// The writer drained the queue between the two attempts; retry.
		}
	}
}

func (w *Writer) drop() {
	w.dropped.Add(1)
	w.metrics.ObserveAudit(false, true, false)
}

func (w *Writer) run() {
	defer w.wg.Done()
	for rec := range w.queue {
		w.metrics.AddAuditDepth(-1)
		w.insert(rec)
	}
}

// insert writes one record under the audit timeout. A failure is logged and
// counted; it is never returned anywhere.
func (w *Writer) insert(rec Record) {
	ctx, cancel := context.WithTimeout(context.Background(), w.timeout)
	defer cancel()

	_, err := w.db.ExecContext(ctx, insertQuery,
		rec.InvocationID,
		float64(rec.ExecutedAt.UnixMicro())/1e6,
		Nullable(Cut(rec.AlertID, MaxAlertID)),
		Cut(rec.ServerName, MaxServerName),
		Cut(rec.ToolName, MaxToolName),
		rec.ParamsJSON,
		rec.Status,
		Nullable(Cut(rec.ErrorCode, MaxErrorCode)),
		rec.DurationMS,
	)
	if err != nil {
		w.metrics.ObserveAudit(false, false, true)
		// The log line carries no parameters: they may hold query text.
		w.logger.Warn("mongodb-ops-mcp: audit insert failed", "invocation_id", rec.InvocationID, "error", err)
		return
	}
	w.metrics.ObserveAudit(true, false, false)
}

// Close stops accepting records and waits for the queued ones to be written
// or for ctx to end, whichever comes first.
func (w *Writer) Close(ctx context.Context) error {
	w.sendMu.Lock()
	if w.closed {
		w.sendMu.Unlock()
		return nil
	}
	w.closed = true
	close(w.queue)
	w.sendMu.Unlock()

	done := make(chan struct{})
	go func() {
		w.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Dropped returns how many records were dropped because the queue was full.
func (w *Writer) Dropped() uint64 { return w.dropped.Load() }

// Cut shortens a value to max characters. The audit columns are sized in
// characters, and so is the bound on a logged caller identity.
func Cut(s string, max int) string {
	if utf8.RuneCountInString(s) <= max {
		return s
	}
	return string([]rune(s)[:max])
}

// Nullable maps an absent value to nil: SQL NULL in an audit row, and a
// JSON null where an envelope reports a value that is not there.
func Nullable(s string) any {
	if s == "" {
		return nil
	}
	return s
}
