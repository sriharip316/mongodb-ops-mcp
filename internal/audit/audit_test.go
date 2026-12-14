package audit

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"

	"github.com/sriharip316/mongodb-ops-mcp/internal/metrics"
)

var executedAt = time.Date(2026, 12, 12, 10, 30, 0, 123e6, time.UTC)

func rec(id string) Record {
	return Record{
		InvocationID: id,
		ExecutedAt:   executedAt,
		AlertID:      "alert-1",
		ServerName:   "mongo-prod-shard02-a",
		ToolName:     "get_server_status",
		ParamsJSON:   `{"server_name":"mongo-prod-shard02-a"}`,
		Status:       "ok",
		DurationMS:   142,
	}
}

func harness(t *testing.T, queueSize int) (*Writer, sqlmock.Sqlmock, *bytes.Buffer) {
	t.Helper()
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	logs := &bytes.Buffer{}
	logger := slog.New(slog.NewTextHandler(logs, nil))
	w := NewWriter(db, queueSize, time.Second, metrics.New("test", time.Now()), logger)
	return w, mock, logs
}

func expectInsert(mock sqlmock.Sqlmock, r Record) *sqlmock.ExpectedExec {
	return mock.ExpectExec(regexp.QuoteMeta(insertQuery)).WithArgs(
		r.InvocationID,
		float64(r.ExecutedAt.UnixMicro())/1e6,
		nullable(r.AlertID),
		r.ServerName,
		r.ToolName,
		r.ParamsJSON,
		r.Status,
		nullable(r.ErrorCode),
		r.DurationMS,
	)
}

func closeSoon(t *testing.T, w *Writer) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	if err := w.Close(ctx); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func TestWriterInsertsOneRowPerRecord(t *testing.T) {
	w, mock, _ := harness(t, 8)
	failed := rec("id-2")
	failed.Status, failed.ErrorCode, failed.AlertID = "blocked", "GUARDRAIL_BLOCKED", ""
	expectInsert(mock, rec("id-1")).WillReturnResult(sqlmock.NewResult(1, 1))
	expectInsert(mock, failed).WillReturnResult(sqlmock.NewResult(1, 1))
	w.Start()

	w.Enqueue(rec("id-1"))
	w.Enqueue(failed)
	closeSoon(t, w)

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Errorf("inserts: %v", err)
	}
}

func TestInsertIsPlainAndCarriesEveryColumn(t *testing.T) {
	// The mcp_ops account holds INSERT alone, so the statement must not
	// need UPDATE (ON DUPLICATE KEY UPDATE would be rejected).
	up := strings.ToUpper(insertQuery)
	if strings.Contains(up, "ON DUPLICATE") || strings.Contains(up, "REPLACE") || strings.Contains(up, "IGNORE") {
		t.Errorf("the audit statement needs more than INSERT:\n%s", insertQuery)
	}
	for _, col := range []string{"invocation_id", "executed_at", "alert_id", "server_name", "tool_name", "params_json", "status", "error_code", "duration_ms"} {
		if !strings.Contains(insertQuery, col) {
			t.Errorf("the audit statement does not write %s", col)
		}
	}
	if strings.Count(insertQuery, "?") != 9 {
		t.Errorf("the statement binds %d placeholders, want 9", strings.Count(insertQuery, "?"))
	}
}

func TestWriterSurvivesAFailedInsert(t *testing.T) {
	w, mock, logs := harness(t, 8)
	expectInsert(mock, rec("id-1")).WillReturnError(errors.New("Error 1142: INSERT command denied"))
	expectInsert(mock, rec("id-2")).WillReturnResult(sqlmock.NewResult(1, 1))
	w.Start()

	w.Enqueue(rec("id-1"))
	w.Enqueue(rec("id-2"))
	closeSoon(t, w)

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Errorf("a failed insert stopped the writer: %v", err)
	}
	out := logs.String()
	if !strings.Contains(out, "audit insert failed") || !strings.Contains(out, "id-1") {
		t.Errorf("the failure was not logged with its invocation id:\n%s", out)
	}
	if strings.Contains(out, "mongo-prod-shard02-a") {
		t.Errorf("the log line carries tool parameters:\n%s", out)
	}
}

func TestWriterDropsTheOldestWhenTheQueueIsFull(t *testing.T) {
	w, mock, _ := harness(t, 2)
	// Only the last two records fit; the first three are dropped, oldest first.
	expectInsert(mock, rec("id-4")).WillReturnResult(sqlmock.NewResult(1, 1))
	expectInsert(mock, rec("id-5")).WillReturnResult(sqlmock.NewResult(1, 1))

	for i := 1; i <= 5; i++ {
		w.Enqueue(rec("id-" + string(rune('0'+i))))
	}
	if got := w.Dropped(); got != 3 {
		t.Fatalf("Dropped = %d, want 3", got)
	}

	w.Start()
	closeSoon(t, w)
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Errorf("the newest records were not the ones kept: %v", err)
	}
}

func TestWriterCloseDrainsTheQueue(t *testing.T) {
	// The queue holds every record, so none is dropped before Close.
	w, mock, _ := harness(t, 32)
	for i := 1; i <= 20; i++ {
		expectInsert(mock, rec("id-"+string(rune('0'+i)))).WillReturnResult(sqlmock.NewResult(1, 1))
	}
	w.Start()
	for i := 1; i <= 20; i++ {
		w.Enqueue(rec("id-" + string(rune('0'+i))))
	}

	closeSoon(t, w)
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Errorf("Close returned before every record was written: %v", err)
	}
	if got := w.Dropped(); got != 0 {
		t.Errorf("Dropped = %d, want 0", got)
	}
}

func TestWriterEnqueueAfterCloseIsDroppedNotPanicked(t *testing.T) {
	w, mock, _ := harness(t, 8)
	w.Start()
	closeSoon(t, w)

	w.Enqueue(rec("late"))
	if got := w.Dropped(); got != 1 {
		t.Errorf("Dropped = %d, want 1", got)
	}
	// A second Close is harmless.
	closeSoon(t, w)
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Error(err)
	}
}

func TestWriterCloseHonorsTheContext(t *testing.T) {
	w, mock, _ := harness(t, 8)
	// An insert that never completes: the first record is picked up and
	// blocks until the insert timeout (one second).
	expectInsert(mock, rec("id-1")).WillDelayFor(3 * time.Second).WillReturnResult(sqlmock.NewResult(1, 1))
	w.Start()
	w.Enqueue(rec("id-1"))

	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	if err := w.Close(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("Close = %v, want the context deadline", err)
	}
}

func TestWriterValuesFitTheirColumns(t *testing.T) {
	long := strings.Repeat("é", 300) // 600 bytes, 300 characters
	r := rec("id-1")
	r.ServerName, r.ErrorCode, r.ToolName, r.AlertID = long, "E", "T", "A"

	if got := cut(r.ServerName, MaxServerName); utf8Len(got) != MaxServerName || !strings.HasPrefix(long, got) {
		t.Errorf("cut(server_name) keeps %d characters, want %d", utf8Len(got), MaxServerName)
	}
	if cut("short", 10) != "short" {
		t.Error("cut changed a value that already fits")
	}
	if nullable("") != nil || nullable("x") != "x" {
		t.Error("nullable must map an absent value to NULL")
	}

	// The arguments as the writer binds them.
	bound := r
	bound.ServerName = cut(r.ServerName, MaxServerName)
	w, mock, _ := harness(t, 8)
	expectInsert(mock, bound).WillReturnResult(sqlmock.NewResult(1, 1))
	w.Start()
	w.Enqueue(r)
	closeSoon(t, w)
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Errorf("bind arguments differ: %v", err)
	}
}

func TestWriterIsSafeUnderConcurrentUse(t *testing.T) {
	w, _, _ := harness(t, 8)
	w.Start()

	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			for range 200 {
				w.Enqueue(rec("id"))
			}
		})
	}
	// sqlmock is not told what to expect, so every insert fails; that is
	// fine here, the point is that nothing deadlocks or panics.
	wg.Wait()
	closeSoon(t, w)
	closeSoon(t, w)
}

func utf8Len(s string) int { return len([]rune(s)) }
