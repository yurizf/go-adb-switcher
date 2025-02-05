package encoding

import (
	"encoding/gob"
	"time"
)

// gob is too smart for its own good.
// https://pkg.go.dev/encoding/gob:
// "The source and destination values/types need not correspond exactly."
// as a result, encoded Footer defined like this
//
//	type Footer struct {
//		ID         string
//		TotalCount int
//	}
// without an error decoded into Header defined like
// type Header struct {
//	ID     string
//	Fields []string
//}
// ignoring Header.TotalCount, replacing Header.ID with Footer.ID,
// and preserving Header.Fields as they were in the instance whose
// pointer passed to the decoder. So, in essence, it decodes any common
// field(s) it finds ignoring the rest. Took me a while to figure this out

// example: https://goplay.tools/snippet/MqfR_FgCKk4
// to work around it we have to name ID field differently
type Header struct {
	HID    string
	Fields []string
}

type Row struct {
	ID     string
	Number int
	Fields []any
}

type Footer struct {
	FID        string
	TotalCount int
}

// a subset of the interface implemented (but not defined) in
// database/sql.go
// type Rows
//	func (rs *Rows) Close() error
//	func (rs *Rows) ColumnTypes() ([]*ColumnType, error)
//	func (rs *Rows) Columns() ([]string, error)
//	func (rs *Rows) Err() error
//	func (rs *Rows) Next() bool
//	func (rs *Rows) NextResultSet() bool
//	func (rs *Rows) Scan(dest ...any) error

type Rows interface {
	Next() bool
	Scan(dest ...any) error
	// Err() error
	Close() error
	// Columns returns the column names.
	// Columns returns an error if the rows are closed.
	Columns() ([]string, error)

	// can't use it
	// ColumnTypes() ([]*sql.ColumnType, error)
	// gob: type sql.ColumnType has no exported fields
}

func initGOB() {
	gob.Register(Header{})
	gob.Register(Footer{})
	gob.Register(Row{})
	gob.Register(time.Now())
	gob.Register([]byte{})
}
