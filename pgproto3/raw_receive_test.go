package pgproto3_test

import (
	"bytes"
	"io"
	"testing"

	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestFrontendReceiveRawBatch(t *testing.T) {
	t.Parallel()

	row, err := (&pgproto3.DataRow{Values: [][]byte{[]byte("row")}}).Encode(nil)
	require.NoError(t, err)
	ready := []byte{'Z', 0, 0, 0, 5, 'I'}
	wire := append(bytes.Repeat(row, 3), ready...)
	f := pgproto3.NewFrontend(bytes.NewReader(wire), io.Discard)

	batch, err := f.ReceiveRawBatch('D', 2*len(row))
	require.NoError(t, err)
	require.Len(t, batch, 2)
	for _, msg := range batch {
		assert.IsType(t, &pgproto3.RawDataRow{}, msg)
	}
	assert.Equal(t, wire[:2*len(row)], encodeRawMessages(t, batch))

	batch, err = f.ReceiveRawBatch('D', len(wire))
	require.NoError(t, err)
	require.Len(t, batch, 1)
	assert.IsType(t, &pgproto3.RawDataRow{}, batch[0])
	assert.Equal(t, row, encodeRawMessages(t, batch))

	batch, err = f.ReceiveRawBatch('D', len(wire))
	require.NoError(t, err)
	require.Nil(t, batch)

	msg, err := f.Receive()
	require.NoError(t, err)
	assert.Equal(t, &pgproto3.ReadyForQuery{TxStatus: 'I'}, msg)
}

func TestFrontendPeekMessageTypeLeavesAuthenticationPending(t *testing.T) {
	t.Parallel()

	challenge := &pgproto3.AuthenticationSASL{AuthMechanisms: []string{"SCRAM-SHA-256"}}
	wire, err := challenge.Encode(nil)
	require.NoError(t, err)
	frontend := pgproto3.NewFrontend(bytes.NewReader(wire), io.Discard)
	var trace bytes.Buffer
	frontend.Trace(&trace, pgproto3.TracerOptions{SuppressTimestamps: true})

	for range 2 {
		kind, err := frontend.PeekMessageType()
		require.NoError(t, err)
		assert.Equal(t, byte('R'), kind)
	}
	assert.Equal(t, uint32(pgproto3.AuthTypeOk), frontend.GetAuthType())
	assert.Empty(t, trace.String())

	msg, err := frontend.Receive()
	require.NoError(t, err)
	assert.Equal(t, challenge, msg)
	assert.Equal(t, uint32(pgproto3.AuthTypeSASL), frontend.GetAuthType())
	assert.Equal(t, 1, bytes.Count(trace.Bytes(), []byte("AuthenticationSASL")))
}

func TestFrontendReceiveRawBatchLeavesAuthenticationForTypedReceive(t *testing.T) {
	t.Parallel()

	challenge := &pgproto3.AuthenticationSASL{AuthMechanisms: []string{"SCRAM-SHA-256"}}
	wire, err := challenge.Encode(nil)
	require.NoError(t, err)
	frontend := pgproto3.NewFrontend(bytes.NewReader(wire), io.Discard)

	raw, err := frontend.ReceiveRawBatch('R', len(wire))
	require.NoError(t, err)
	require.Nil(t, raw)
	assert.Equal(t, uint32(pgproto3.AuthTypeOk), frontend.GetAuthType())

	msg, err := frontend.Receive()
	require.NoError(t, err)
	require.Equal(t, challenge, msg)
	require.Equal(t, uint32(pgproto3.AuthTypeSASL), frontend.GetAuthType())

	reply := &pgproto3.SASLInitialResponse{AuthMechanism: "SCRAM-SHA-256", Data: []byte("n,,n=*,r=test")}
	clientWire, err := reply.Encode(nil)
	require.NoError(t, err)
	backend := pgproto3.NewBackend(bytes.NewReader(clientWire), io.Discard)
	require.NoError(t, backend.SetAuthType(frontend.GetAuthType()))
	got, err := backend.Receive()
	require.NoError(t, err)
	assert.Equal(t, reply, got)
}

func TestFrontendReceiveRawBatchLeavesPartialMessage(t *testing.T) {
	t.Parallel()

	row := []byte{'D', 0, 0, 0, 6, 0, 0}
	server := &interruptReader{}
	server.push(append(bytes.Clone(row), row[:5]...))
	f := pgproto3.NewFrontend(server, io.Discard)

	batch, err := f.ReceiveRawBatch('D', 4096)
	require.NoError(t, err)
	require.Len(t, batch, 1)
	assert.Equal(t, row, encodeRawMessages(t, batch))

	_, err = f.ReceiveRawBatch('D', 0)
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	server.push(row[5:])
	msg, err := f.Receive()
	require.NoError(t, err)
	require.IsType(t, &pgproto3.DataRow{}, msg)
	assert.Empty(t, msg.(*pgproto3.DataRow).Values)
}

func TestFrontendReceiveRawDefersToInterruptedTypedReceive(t *testing.T) {
	t.Parallel()

	server := &interruptReader{}
	server.push([]byte{'Z', 0, 0, 0, 5})
	f := pgproto3.NewFrontend(server, io.Discard)
	_, err := f.Receive()
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	kind, err := f.PeekMessageType()
	require.NoError(t, err)
	assert.Equal(t, byte('Z'), kind)

	raw, err := f.ReceiveRawBatch('Z', 4096)
	require.NoError(t, err)
	assert.Nil(t, raw)

	server.push([]byte{'I'})
	msg, err := f.Receive()
	require.NoError(t, err)
	assert.Equal(t, &pgproto3.ReadyForQuery{TxStatus: 'I'}, msg)
}

func TestFrontendReceiveRawDefersToActiveTracer(t *testing.T) {
	t.Parallel()

	wire := []byte{'Z', 0, 0, 0, 5, 'I'}
	f := pgproto3.NewFrontend(bytes.NewReader(wire), io.Discard)
	var trace bytes.Buffer
	f.Trace(&trace, pgproto3.TracerOptions{SuppressTimestamps: true})

	raw, err := f.ReceiveRawBatch('Z', 0)
	require.NoError(t, err)
	assert.Nil(t, raw)

	msg, err := f.Receive()
	require.NoError(t, err)
	assert.Equal(t, &pgproto3.ReadyForQuery{TxStatus: 'I'}, msg)
	assert.Contains(t, trace.String(), "ReadyForQuery")
}

func TestFrontendReceiveRawInvalidMessageLength(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		wire []byte
	}{
		{name: "below minimum", wire: []byte{'D', 0, 0, 0, 3}},
		{name: "negative", wire: []byte{'D', 0xff, 0xff, 0xff, 0xff}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := pgproto3.NewFrontend(bytes.NewReader(tt.wire), io.Discard)
			raw, err := f.ReceiveRawBatch('D', 0)
			assert.Nil(t, raw)
			assert.ErrorContains(t, err, "invalid message length")
		})
	}
}

func TestFrontendReceiveRawUnexpectedEOF(t *testing.T) {
	t.Parallel()

	f := pgproto3.NewFrontend(bytes.NewReader([]byte{'D', 0, 0, 0}), io.Discard)
	raw, err := f.ReceiveRawBatch('D', 0)
	assert.Nil(t, raw)
	assert.ErrorIs(t, err, io.ErrUnexpectedEOF)
}

func TestFrontendReceiveRawExceededMaxBodyLen(t *testing.T) {
	t.Parallel()

	f := pgproto3.NewFrontend(bytes.NewReader([]byte{'D', 0, 0, 0, 7}), io.Discard)
	f.SetMaxBodyLen(2)

	raw, err := f.ReceiveRawBatch('D', 0)
	assert.Nil(t, raw)
	var bodyLenErr *pgproto3.ExceededMaxBodyLenErr
	require.ErrorAs(t, err, &bodyLenErr)
	assert.Equal(t, 2, bodyLenErr.MaxExpectedBodyLen)
	assert.Equal(t, 3, bodyLenErr.ActualBodyLen)
}

func TestFrontendReceiveRawMessageLargerThanReadBuffer(t *testing.T) {
	t.Parallel()

	row, err := (&pgproto3.DataRow{Values: [][]byte{bytes.Repeat([]byte("x"), 16<<10)}}).Encode(nil)
	require.NoError(t, err)
	f := pgproto3.NewFrontend(bytes.NewReader(row), io.Discard)
	raw, err := f.ReceiveRawBatch('D', 1)
	require.NoError(t, err)
	require.Len(t, raw, 1)
	assert.Equal(t, row, encodeRawMessages(t, raw))
}

func TestRawDataRowDecode(t *testing.T) {
	t.Parallel()

	msg := &pgproto3.RawDataRow{}
	row, err := (&pgproto3.DataRow{Values: [][]byte{[]byte("new")}}).Encode(nil)
	require.NoError(t, err)
	require.NoError(t, msg.Decode(row[5:]))
	assert.Equal(t, len(row), msg.WireSize())
	encoded, err := msg.Encode(nil)
	require.NoError(t, err)
	assert.Equal(t, row, encoded)
}

func TestFrontendReceiveRawBatchPreservesOtherMessageTypes(t *testing.T) {
	t.Parallel()

	completion, err := (&pgproto3.CommandComplete{CommandTag: []byte("SELECT 1")}).Encode(nil)
	require.NoError(t, err)
	wire := bytes.Repeat(completion, 2)
	f := pgproto3.NewFrontend(bytes.NewReader(wire), io.Discard)

	batch, err := f.ReceiveRawBatch('C', len(wire))
	require.NoError(t, err)
	require.Len(t, batch, 2)
	for _, msg := range batch {
		assert.IsType(t, &pgproto3.RawBackendMessage{}, msg)
	}
	assert.Equal(t, wire, encodeRawMessages(t, batch))
}

func encodeRawMessages(t *testing.T, messages []pgproto3.BackendMessage) []byte {
	t.Helper()

	var encoded []byte
	for _, msg := range messages {
		var err error
		encoded, err = msg.Encode(encoded)
		require.NoError(t, err)
	}
	return encoded
}

func BenchmarkFrontendForwardDataRows(b *testing.B) {
	const rows = 128
	values := make([][]byte, 20)
	for i := range values {
		values[i] = []byte("example value")
	}
	row, err := (&pgproto3.DataRow{Values: values}).Encode(nil)
	if err != nil {
		b.Fatal(err)
	}
	wire := bytes.Repeat(row, rows)

	b.Run("decode_encode", func(b *testing.B) {
		reader := bytes.NewReader(wire)
		f := pgproto3.NewFrontend(reader, io.Discard)
		buf := make([]byte, 0, len(wire))

		b.ReportAllocs()
		b.SetBytes(int64(len(wire)))
		for b.Loop() {
			reader.Reset(wire)
			buf = buf[:0]
			for range rows {
				msg, err := f.Receive()
				if err != nil {
					b.Fatal(err)
				}
				buf, err = msg.Encode(buf)
				if err != nil {
					b.Fatal(err)
				}
			}
		}
		if !bytes.Equal(buf, wire) {
			b.Fatal("forwarded reply differs from input")
		}
	})

	b.Run("raw_batch", func(b *testing.B) {
		reader := bytes.NewReader(wire)
		f := pgproto3.NewFrontend(reader, io.Discard)
		buf := make([]byte, 0, len(wire))

		b.ReportAllocs()
		b.SetBytes(int64(len(wire)))
		for b.Loop() {
			reader.Reset(wire)
			buf = buf[:0]
			for n := 0; n < rows; {
				kind, err := f.PeekMessageType()
				if err != nil || kind != 'D' {
					b.Fatalf("peek message type: kind=%q, err=%v", kind, err)
				}
				batch, err := f.ReceiveRawBatch(kind, 10<<10)
				if err != nil || len(batch) == 0 {
					b.Fatalf("receive batch: count=%d, err=%v", len(batch), err)
				}
				for _, msg := range batch {
					buf, err = msg.Encode(buf)
					if err != nil {
						b.Fatal(err)
					}
				}
				n += len(batch)
			}
		}
		if !bytes.Equal(buf, wire) {
			b.Fatal("forwarded reply differs from input")
		}
	})
}
