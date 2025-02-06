package messaging

import (
	"encoding/gob"
	"fmt"
	"reflect"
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
// without an error decoded into QueryHeader defined like
// type QueryHeader struct {
//	ID     string
//	Fields []string
//}
// ignoring QueryHeader.TotalCount, replacing QueryHeader.ID with Footer.ID,
// and preserving QueryHeader.Fields as they were in the instance whose
// pointer passed to the decoder. So, in essence, it decodes any common
// field(s) it finds ignoring the rest. Took me a while to figure this out

// example: https://goplay.tools/snippet/MqfR_FgCKk4
// to work around it we have to name ID field differently

// reflect.Type() is an interface. We want to serialize
// the  essential stuff
// https://pkg.go.dev/reflect#Type
type Type struct {
	// Name returns the type's name within its package for a defined type.
	// For other (non-defined) types it returns the empty string.
	Name string
	// PkgPath returns a defined type's package path, that is, the import path
	// that uniquely identifies the package, such as "encoding/base64".
	// If the type was predeclared (string, error) or not defined (*T, struct{},
	// []int, or A where A is an alias for a non-defined type), the package path
	// will be the empty string.
	PkgPath string
	// Size returns the number of bytes needed to store
	// a value of the given type; it is analogous to unsafe.Sizeof.
	Size uintptr
	// https://pkg.go.dev/reflect#Kind
	Kind reflect.Kind
}

type Field struct {
	Name string
	Type Type
}

type Query struct {
	Fields []Field
	Empty  bool
}

type Insert struct {
	LastInsertId int64
	RowsAffected int64
}

// this stuff turned out to be the only way
// to make gob decode recognize unknown types
// for some reason it stopped producing wrong type error

const HeaderType = "header"
const RowType = "row"
const FooterType = "footer"

type MessageType interface {
	Type() string
}

type Header struct {
	ID string
	Query
	Err error
	Insert
}

func (h Header) Type() string { return HeaderType }

type Row struct {
	ID     string
	Number int
	Fields []any
}

func (r Row) Type() string { return RowType }

type Footer struct {
	ID         string
	TotalCount int
	Err        error
}

func (f Footer) Type() string { return FooterType }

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
//

func initGOB() {
	var k reflect.Kind

	gob.Register(Header{})
	gob.Register(Insert{})
	gob.Register(Query{})
	gob.Register(Footer{})
	gob.Register(Row{})
	gob.Register(time.Now())
	gob.Register([]byte{})
	gob.Register(k)
	gob.Register(Type{})
	gob.Register(Field{})
	gob.Register(fmt.Errorf(""))

}
