package encoding

import (
	"bytes"
	"encoding/gob"
	"errors"
)

// This package supports client to dbswitcher communications
// While client's requests are trivial, responses possibly
// dealing with large result sets are not.
// we want to stream them, so that the consumer could start
// getting result records before the whole result set has been
// read off the wire ( a message broker) and instantiated in memory,
// which might not even be possible for large result sets.
// Therefore, I imagine the response to be structured as
// the header containing the slice of fields definitions
// followed by records - slices of values - followed by the footer
// indicating the end of the result set being transmitted.
// So, the response looks like header + row + row + ... + last row + footer.
// This should work even if the messages are coming out of the order.
// various optimization techniques, like compression or message batching
// belong to the transport (message broker) lower level. We don't
// care about them here.
// Producer uses the MessageBuilder interface
// Consumer  - MessageReceiver

var ErrNoNext = errors.New("record not found")

type Producer struct {
	headerCalled   bool
	columns        int
	id             string
	count          int
	firstRowFields []any
}

type MessageBuilder interface {
	Header(rows Rows) (*bytes.Buffer, error)
	Next(rows Rows) (*bytes.Buffer, error)
}

func (rs *Producer) Header(rows Rows) (*bytes.Buffer, error) {
	if rs.headerCalled {
		return nil, errors.New("header called more than once")
	}

	if rows.Next() {
		columns, err := rows.Columns()
		if err != nil {
			return nil, err
		}
		rs.headerCalled = true
		rs.columns = len(columns)

		h := Header{
			HID:    rs.id,
			Fields: columns,
		}

		rs.firstRowFields = make([]any, len(columns))

		pointers := make([]any, len(columns))
		for i := range rs.firstRowFields {
			pointers[i] = &rs.firstRowFields[i]
		}

		// remember
		if err = rows.Scan(pointers...); err != nil {
			return nil, err
		}

		buf := new(bytes.Buffer)
		// encode header
		if err := gob.NewEncoder(buf).Encode(h); err != nil {
			return nil, err
		}
		return buf, nil
	}
	return nil, ErrNoNext
}

func (rs *Producer) Next(rows Rows) (*bytes.Buffer, error) {
	if rs.firstRowFields != nil {
		row := Row{rs.id, 0, rs.firstRowFields}
		rs.firstRowFields = nil
		buf := new(bytes.Buffer)
		if err := gob.NewEncoder(buf).Encode(row); err != nil {
			return nil, err
		}
		return buf, nil
	}

	if rows.Next() {
		rs.count++
		row := Row{rs.id, rs.count, make([]any, rs.columns)}
		pointers := make([]any, rs.columns)
		for i := range row.Fields {
			pointers[i] = &row.Fields[i]
		}
		if err := rows.Scan(pointers...); err != nil {
			return nil, err
		}

		buf := new(bytes.Buffer)
		// encode header
		if err := gob.NewEncoder(buf).Encode(row); err != nil {
			return nil, err
		}
		return buf, nil
	}
	// no more records
	footer := Footer{rs.id, rs.count}
	buf := new(bytes.Buffer)
	err := gob.NewEncoder(buf).Encode(footer)
	if err != nil {
		return nil, err
	}
	return buf, ErrNoNext
}
