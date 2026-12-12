package pgproto3_test

import (
	"bytes"
	"io"
	"testing"

	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestFrontendReceiveRaw(t *testing.T) {
	t.Parallel()

	row, err := (&pgproto3.DataRow{Values: [][]byte{[]byte("row")}}).Encode(nil)
	require.NoError(t, err)
	ready := []byte{'Z', 0, 0, 0, 5, 'I'}
	wire := append(bytes.Repeat(row, 2), ready...)
	f := pgproto3.NewFrontend(bytes.NewReader(wire), io.Discard)

	for range 2 {
		raw, err := f.ReceiveRaw()
		require.NoError(t, err)
		require.IsType(t, &pgproto3.RawBackendMessage{}, raw)
		assert.Equal(t, byte('D'), raw.(*pgproto3.RawBackendMessage).MessageType())
		encoded, err := raw.Encode(nil)
		require.NoError(t, err)
		assert.Equal(t, row, encoded)
	}

	kind, err := f.PeekMessageType()
	require.NoError(t, err)
	assert.Equal(t, byte('Z'), kind)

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

func TestFrontendReceiveRawLeavesAuthenticationForTypedReceive(t *testing.T) {
	t.Parallel()

	challenge := &pgproto3.AuthenticationSASL{AuthMechanisms: []string{"SCRAM-SHA-256"}}
	wire, err := challenge.Encode(nil)
	require.NoError(t, err)
	frontend := pgproto3.NewFrontend(bytes.NewReader(wire), io.Discard)

	raw, err := frontend.ReceiveRaw()
	require.ErrorIs(t, err, pgproto3.ErrRawReceiveUnavailable)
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

func TestFrontendReceiveRawLeavesPartialMessage(t *testing.T) {
	t.Parallel()

	row := []byte{'D', 0, 0, 0, 6, 0, 0}
	server := &interruptReader{}
	server.push(append(bytes.Clone(row), row[:5]...))
	f := pgproto3.NewFrontend(server, io.Discard)

	raw, err := f.ReceiveRaw()
	require.NoError(t, err)
	require.IsType(t, &pgproto3.RawBackendMessage{}, raw)
	assert.Equal(t, byte('D'), raw.(*pgproto3.RawBackendMessage).MessageType())
	encoded, err := raw.Encode(nil)
	require.NoError(t, err)
	assert.Equal(t, row, encoded)

	_, err = f.ReceiveRaw()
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

	raw, err := f.ReceiveRaw()
	require.ErrorIs(t, err, pgproto3.ErrRawReceiveUnavailable)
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

	raw, err := f.ReceiveRaw()
	require.ErrorIs(t, err, pgproto3.ErrRawReceiveUnavailable)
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
			raw, err := f.ReceiveRaw()
			assert.Nil(t, raw)
			assert.ErrorContains(t, err, "invalid message length")
		})
	}
}

func TestFrontendReceiveRawUnexpectedEOF(t *testing.T) {
	t.Parallel()

	f := pgproto3.NewFrontend(bytes.NewReader([]byte{'D', 0, 0, 0}), io.Discard)
	raw, err := f.ReceiveRaw()
	assert.Nil(t, raw)
	assert.ErrorIs(t, err, io.ErrUnexpectedEOF)
}

func TestFrontendReceiveRawExceededMaxBodyLen(t *testing.T) {
	t.Parallel()

	f := pgproto3.NewFrontend(bytes.NewReader([]byte{'D', 0, 0, 0, 7}), io.Discard)
	f.SetMaxBodyLen(2)

	raw, err := f.ReceiveRaw()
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
	raw, err := f.ReceiveRaw()
	require.NoError(t, err)
	require.IsType(t, &pgproto3.RawBackendMessage{}, raw)
	assert.Equal(t, byte('D'), raw.(*pgproto3.RawBackendMessage).MessageType())
	encoded, err := raw.Encode(nil)
	require.NoError(t, err)
	assert.Equal(t, row, encoded)
}

func TestRawBackendMessageDecode(t *testing.T) {
	t.Parallel()

	row := []byte{'D', 0, 0, 0, 6, 0, 0}
	f := pgproto3.NewFrontend(bytes.NewReader(row), io.Discard)
	msg, err := f.ReceiveRaw()
	require.NoError(t, err)
	require.IsType(t, &pgproto3.RawBackendMessage{}, msg)
	raw := msg.(*pgproto3.RawBackendMessage)

	newRow, err := (&pgproto3.DataRow{Values: [][]byte{[]byte("new")}}).Encode(nil)
	require.NoError(t, err)
	require.NoError(t, raw.Decode(newRow[5:]))
	assert.Equal(t, byte('D'), raw.MessageType())
	assert.Equal(t, len(newRow), raw.WireSize())
	encoded, err := raw.Encode(nil)
	require.NoError(t, err)
	assert.Equal(t, newRow, encoded)
}

func TestFrontendReceiveRawOtherMessageType(t *testing.T) {
	t.Parallel()

	wire, err := (&pgproto3.CommandComplete{CommandTag: []byte("SELECT 1")}).Encode(nil)
	require.NoError(t, err)
	f := pgproto3.NewFrontend(bytes.NewReader(wire), io.Discard)

	raw, err := f.ReceiveRaw()
	require.NoError(t, err)
	require.IsType(t, &pgproto3.RawBackendMessage{}, raw)
	assert.Equal(t, byte('C'), raw.(*pgproto3.RawBackendMessage).MessageType())
	encoded, err := raw.Encode(nil)
	require.NoError(t, err)
	assert.Equal(t, wire, encoded)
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

	b.Run("raw", func(b *testing.B) {
		reader := bytes.NewReader(wire)
		f := pgproto3.NewFrontend(reader, io.Discard)
		buf := make([]byte, 0, len(wire))

		b.ReportAllocs()
		b.SetBytes(int64(len(wire)))
		for b.Loop() {
			reader.Reset(wire)
			buf = buf[:0]
			for range rows {
				kind, err := f.PeekMessageType()
				if err != nil || kind != 'D' {
					b.Fatalf("peek message type: kind=%q, err=%v", kind, err)
				}
				msg, err := f.ReceiveRaw()
				if err != nil || msg == nil {
					b.Fatalf("receive raw message: msg=%v, err=%v", msg, err)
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
}
