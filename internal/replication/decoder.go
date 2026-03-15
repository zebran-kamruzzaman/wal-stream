package replication

import (
	"context"
	"encoding/binary"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"
)

// RelationMessage holds the cached schema for one table.
// Postgres sends this before any row events for a table — we must cache it
// so we know column names when Insert/Update/Delete events arrive.
type RelationMessage struct {
	RelationID uint32
	Namespace  string
	Name       string
	Columns    []Column
}

// Column is one column from a RelationMessage.
type Column struct {
	Name string
	Type uint32
}

// Decoder reads pgoutput binary messages from the replication stream
// and converts them into ChangeEvents.
type Decoder struct {
	relations map[uint32]RelationMessage
}

// NewDecoder creates a fresh Decoder.
func NewDecoder() *Decoder {
	return &Decoder{
		relations: make(map[uint32]RelationMessage),
	}
}

// Next reads and decodes one message from the replication connection.
// Returns:
//   - (event, 0, nil)      for INSERT/UPDATE/DELETE
//   - (nil, lsn, nil)      for COMMIT — caller should ACK this LSN
//   - (nil, 0, nil)        for keepalives and bookkeeping messages
//   - (nil, 0, err)        on error
//
// Next reads one raw message from the connection then decodes it.
func (d *Decoder) Next(ctx context.Context, conn *pgconn.PgConn) (*ChangeEvent, uint64, error) {
	msg, err := conn.ReceiveMessage(ctx)
	if err != nil {
		return nil, 0, err
	}
	return d.Decode(msg)
}

// Decode decodes an already-received raw message.
func (d *Decoder) Decode(msg pgproto3.BackendMessage) (*ChangeEvent, uint64, error) {
	cd, ok := msg.(*pgproto3.CopyData)
	if !ok {
		return nil, 0, nil
	}
	return d.decode(cd.Data)
}

func (d *Decoder) decode(data []byte) (*ChangeEvent, uint64, error) {
	if len(data) == 0 {
		return nil, 0, nil
	}

	switch data[0] {
	case 'w': // XLogData — actual WAL message
		// Skip the 25-byte header:
		// 1 byte  message type ('w')
		// 8 bytes WAL start LSN
		// 8 bytes WAL end LSN
		// 8 bytes server clock
		if len(data) < 25 {
			return nil, 0, nil
		}
		return d.decodeWAL(data[25:])

	case 'k': // Primary keepalive message — nothing to decode
		return nil, 0, nil

	default:
		return nil, 0, nil
	}
}

func (d *Decoder) decodeWAL(data []byte) (*ChangeEvent, uint64, error) {
	if len(data) == 0 {
		return nil, 0, nil
	}

	switch data[0] {
	case 'R': // Relation
		d.decodeRelation(data[1:])
		return nil, 0, nil

	case 'B': // Begin
		return nil, 0, nil

	case 'C': // Commit
		if len(data) < 18 {
			return nil, 0, nil
		}
		// Commit message layout:
		// 1 byte  flags
		// 8 bytes commit LSN
		// 8 bytes end LSN
		// 8 bytes timestamp
		lsn := binary.BigEndian.Uint64(data[2:10])
		return nil, lsn, nil

	case 'I': // Insert
		return d.decodeInsert(data[1:])

	case 'U': // Update
		return d.decodeUpdate(data[1:])

	case 'D': // Delete
		return d.decodeDelete(data[1:])

	default:
		return nil, 0, nil
	}
}

func (d *Decoder) decodeRelation(data []byte) {
	if len(data) < 6 {
		return
	}
	pos := 0

	relID := binary.BigEndian.Uint32(data[pos:])
	pos += 4

	ns, n := readCString(data, pos)
	pos += n

	name, n := readCString(data, pos)
	pos += n

	pos++ // replica identity flag

	if pos+2 > len(data) {
		return
	}
	numCols := int(binary.BigEndian.Uint16(data[pos:]))
	pos += 2

	cols := make([]Column, 0, numCols)
	for i := 0; i < numCols && pos < len(data); i++ {
		pos++ // flags byte
		colName, n := readCString(data, pos)
		pos += n
		if pos+8 > len(data) {
			break
		}
		typeOID := binary.BigEndian.Uint32(data[pos:])
		pos += 4
		pos += 4 // type modifier
		cols = append(cols, Column{Name: colName, Type: typeOID})
	}

	d.relations[relID] = RelationMessage{
		RelationID: relID,
		Namespace:  ns,
		Name:       name,
		Columns:    cols,
	}
}

func (d *Decoder) decodeInsert(data []byte) (*ChangeEvent, uint64, error) {
	if len(data) < 7 {
		return nil, 0, nil
	}
	relID := binary.BigEndian.Uint32(data[0:4])
	rel, ok := d.relations[relID]
	if !ok {
		return nil, 0, fmt.Errorf("unknown relation %d", relID)
	}

	pos := 4
	pos++ // 'N' new tuple marker

	after, _, err := decodeTuple(data[pos:], rel.Columns)
	if err != nil {
		return nil, 0, fmt.Errorf("insert tuple: %w", err)
	}

	return &ChangeEvent{
		Schema:    rel.Namespace,
		Table:     rel.Name,
		Operation: "INSERT",
		After:     after,
		Timestamp: time.Now().UTC(),
	}, 0, nil
}

func (d *Decoder) decodeUpdate(data []byte) (*ChangeEvent, uint64, error) {
	if len(data) < 5 {
		return nil, 0, nil
	}
	relID := binary.BigEndian.Uint32(data[0:4])
	rel, ok := d.relations[relID]
	if !ok {
		return nil, 0, fmt.Errorf("unknown relation %d", relID)
	}

	pos := 4
	var before map[string]any

	// Postgres may prefix the old tuple with 'O' (old) or 'K' (key only)
	if data[pos] == 'O' || data[pos] == 'K' {
		pos++
		var n int
		var err error
		before, n, err = decodeTuple(data[pos:], rel.Columns)
		if err != nil {
			return nil, 0, fmt.Errorf("update before tuple: %w", err)
		}
		pos += n
	}

	pos++ // 'N' new tuple marker

	after, _, err := decodeTuple(data[pos:], rel.Columns)
	if err != nil {
		return nil, 0, fmt.Errorf("update after tuple: %w", err)
	}

	return &ChangeEvent{
		Schema:    rel.Namespace,
		Table:     rel.Name,
		Operation: "UPDATE",
		Before:    before,
		After:     after,
		Timestamp: time.Now().UTC(),
	}, 0, nil
}

func (d *Decoder) decodeDelete(data []byte) (*ChangeEvent, uint64, error) {
	if len(data) < 6 {
		return nil, 0, nil
	}
	relID := binary.BigEndian.Uint32(data[0:4])
	rel, ok := d.relations[relID]
	if !ok {
		return nil, 0, fmt.Errorf("unknown relation %d", relID)
	}

	pos := 4
	pos++ // 'O' or 'K' old tuple marker

	before, _, err := decodeTuple(data[pos:], rel.Columns)
	if err != nil {
		return nil, 0, fmt.Errorf("delete tuple: %w", err)
	}

	return &ChangeEvent{
		Schema:    rel.Namespace,
		Table:     rel.Name,
		Operation: "DELETE",
		Before:    before,
		Timestamp: time.Now().UTC(),
	}, 0, nil
}

// decodeTuple reads a pgoutput tuple into a map of column name to value.
// Each column value is prefixed by one byte:
//
//	'n' = null
//	't' = text value (uint32 length, then that many bytes)
//	'u' = unchanged TOAST (treat as nil)
func decodeTuple(data []byte, cols []Column) (map[string]any, int, error) {
	if len(data) < 2 {
		return nil, 0, fmt.Errorf("tuple data too short")
	}

	numCols := int(binary.BigEndian.Uint16(data[0:2]))
	pos := 2
	row := make(map[string]any, numCols)

	for i := 0; i < numCols; i++ {
		if pos >= len(data) {
			break
		}
		typeByte := data[pos]
		pos++

		colName := ""
		if i < len(cols) {
			colName = cols[i].Name
		}

		switch typeByte {
		case 'n':
			row[colName] = nil

		case 't':
			if pos+4 > len(data) {
				return row, pos, nil
			}
			length := int(binary.BigEndian.Uint32(data[pos:]))
			pos += 4
			if pos+length > len(data) {
				return row, pos, nil
			}
			row[colName] = string(data[pos : pos+length])
			pos += length

		case 'u':
			row[colName] = nil
		}
	}

	return row, pos, nil
}

// readCString reads a null-terminated string starting at pos.
// Returns the string and total bytes consumed including the null terminator.
func readCString(data []byte, pos int) (string, int) {
	end := pos
	for end < len(data) && data[end] != 0 {
		end++
	}
	return string(data[pos:end]), end - pos + 1
}
