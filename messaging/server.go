package messaging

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
	err            error
}

// so, if we are streaming it, when we get an error on  Next() record
// header already went down the wire.
// so, we should add error field to footer
type MessageBuilder interface {
	QueryHeader(rows Rows) (*bytes.Buffer, error)
	InsertHeader(err error, nums ...int64) (*bytes.Buffer, error)
	Next(rows Rows) (*bytes.Buffer, error)
}

func encode(a any) (*bytes.Buffer, error) {
	buf := new(bytes.Buffer)
	if err := gob.NewEncoder(buf).Encode(a); err != nil {
		return nil, err
	}
	return buf, nil
}

func (rs *Producer) InsertHeader(err error, nums ...int64) (*bytes.Buffer, error) {
	rs.err = err
	h := Header{
		HID: rs.id,
	}
	if err != nil {
		h.Err = err
		b, eerr := encode(h)
		if eerr != nil {
			return nil, eerr
		}
		return b, nil
	}
	if len(nums) == 2 {
		h.LastInsertId = nums[0]
		h.RowsAffected = nums[1]
		b, eerr := encode(h)
		if eerr != nil {
			return nil, eerr
		}
		return b, nil
	}
	b, eerr := encode(h)
	if eerr != nil {
		return nil, eerr
	}
	return b, nil
}

func (rs *Producer) QueryHeader(rows Rows) (*bytes.Buffer, error) {
	if rs.headerCalled {
		return nil, errors.New("header called more than once")
	}

	h := Header{
		HID: rs.id,
	}

	if rows.Next() {
		columns, err := rows.Columns()
		if err != nil {
			h.Err = err
			rs.err = err
			b, eerr := encode(h)
			if eerr != nil {
				return nil, errors.Join(err, eerr)
			}
			return b, err
		}
		rs.headerCalled = true
		rs.columns = len(columns)

		h.Fields, err = rows.Fields()
		if err != nil {
			h.Err = err
			rs.err = err
			b, eerr := encode(h)
			if eerr != nil {
				return nil, errors.Join(err, eerr)
			}
			return b, err
		}
		h.Empty = false

		rs.firstRowFields = make([]any, len(columns))

		pointers := make([]any, len(columns))
		for i := range rs.firstRowFields {
			pointers[i] = &rs.firstRowFields[i]
		}

		// remember
		if err = rows.Scan(pointers...); err != nil {
			h.Err = err
			rs.err = err
			b, eerr := encode(h)
			if eerr != nil {
				return nil, errors.Join(err, eerr)
			}
			return b, err
		}
	} else {
		h.Empty = true
	}

	buf, err := encode(h)
	return buf, err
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
			rs.err = err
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
	footer := Footer{rs.id, rs.count, rs.err}
	buf := new(bytes.Buffer)
	err := gob.NewEncoder(buf).Encode(footer)
	if err != nil {
		return nil, err
	}
	return buf, ErrNoNext
}
