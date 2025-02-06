package messaging

import (
	"database/sql"
	"fmt"
)

// we don't have to implement everything sql.Rows has.
// instead of ColumnTypes that returns an interface from reflect
// that we can't serialize we will provide Fields() returning []Field

type Rows interface {
	Next() bool
	Scan(dest ...any) error
	Err() error
	Close() error
	// Columns returns the column names.
	// Columns returns an error if the rows are closed.
	Columns() ([]string, error)
	Fields() ([]Field, error)
}

type RowsImpl struct {
	current int
	id      string
	fields  []Field
	records []*Row
	error   error
	empty   bool
	// in case this is the actual
	realDB *sql.Rows
}

func (r *RowsImpl) Next() bool {
	if r.realDB == nil {
		r.current++
		return r.current < len(r.records)
	}

	return r.realDB.Next()
}

func (r *RowsImpl) Scan(dest ...any) error {
	if r.realDB == nil {
		if r.current >= len(r.records) {
			return fmt.Errorf("reached the end of the rows set")
		}

		record := r.records[r.current]

		if len(dest) != len(record.Fields) {
			return fmt.Errorf("expected %d fields, got %d", len(record.Fields), len(dest))
		}

		for i := range dest {
			err := assign(dest[i], record.Fields[i])
			if err != nil {
				return err
			}
		}
		return nil
	}

	return r.realDB.Scan(dest...)
}

func (r *RowsImpl) Close() error {
	if r.realDB == nil {
		return nil
	}

	return r.realDB.Close()
}

func (r *RowsImpl) Columns() ([]string, error) {
	if r.realDB == nil {
		retVal := make([]string, len(r.fields))
		for i, field := range r.fields {
			retVal[i] = field.Name
		}
		return retVal, nil
	}

	return r.realDB.Columns()
}

func (r *RowsImpl) Err() error {
	if r.realDB == nil {
		return r.error
	}

	return r.realDB.Err()
}

func (r *RowsImpl) Fields() ([]Field, error) {
	if r.realDB == nil {
		return r.fields, nil
	}

	types, err := r.realDB.ColumnTypes()
	if err != nil {
		return nil, err
	}

	fields := make([]Field, len(types))
	for i := range types {
		scanType := types[i].ScanType()
		fields[i] = Field{
			Name: types[i].Name(),
			Type: Type{
				Name:    scanType.Name(),
				PkgPath: scanType.PkgPath(),
				Size:    scanType.Size(),
				Kind:    scanType.Kind(),
			},
		}
	}
	return fields, nil
}
