package oracle

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"io"
	"strings"
	"testing"
)

type captureDriver struct {
	lastQuery *string
}

func (d *captureDriver) Open(name string) (driver.Conn, error) {
	return &captureConn{lastQuery: d.lastQuery}, nil
}

type captureConn struct {
	lastQuery *string
}

func (c *captureConn) Prepare(query string) (driver.Stmt, error) { return nil, nil }
func (c *captureConn) Close() error                              { return nil }
func (c *captureConn) Begin() (driver.Tx, error)                 { return nil, nil }
func (c *captureConn) QueryContext(_ context.Context, query string, _ []driver.NamedValue) (driver.Rows, error) {
	*c.lastQuery = query
	return &emptyRows{}, nil
}

type emptyRows struct{}

func (r *emptyRows) Columns() []string              { return []string{"CONSTRAINT_NAME", "COLUMN_LIST"} }
func (r *emptyRows) Close() error                   { return nil }
func (r *emptyRows) Next(dest []driver.Value) error { return io.EOF }

func TestGetOracleSchemaTablePrimaryKeyUsesBackingIndexColumnOrder(t *testing.T) {
	var captured string
	driverName := "capture_oracle_pk_test"
	sql.Register(driverName, &captureDriver{lastQuery: &captured})

	db, err := sql.Open(driverName, "")
	if err != nil {
		t.Fatalf("sql.Open failed: %v", err)
	}
	defer db.Close()

	o := &Oracle{Ctx: context.Background(), OracleDB: db}
	if _, err := o.GetOracleSchemaTablePrimaryKey("scott", "t1"); err != nil {
		t.Fatalf("GetOracleSchemaTablePrimaryKey failed: %v", err)
	}

	normalized := strings.ToLower(captured)
	if !strings.Contains(normalized, "dba_ind_columns") {
		t.Fatalf("expected primary key query to join dba_ind_columns for backing index column order, got:\n%s", captured)
	}
	if !strings.Contains(normalized, "column_position") {
		t.Fatalf("expected primary key query to order by backing index column_position, got:\n%s", captured)
	}
}
