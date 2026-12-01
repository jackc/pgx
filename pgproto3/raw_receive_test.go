package pgproto3_test

import (
	"bytes"
	"io"
	"testing"

	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/stretchr/testify/require"
)

func TestFrontendReceiveRawBatch(t *testing.T) {
	t.Parallel()

	row, err := (&pgproto3.DataRow{Values: [][]byte{[]byte("row")}}).Encode(nil)
	require.NoError(t, err)
	ready := []byte{'Z', 0, 0, 0, 5, 'I'}
	wire := append(bytes.Repeat(row, 3), ready...)
	f := pgproto3.NewFrontendWithReadBufferSize(bytes.NewReader(wire), io.Discard, 32<<10)

	batch, n, err := f.ReceiveRawBatch('D', 2*len(row))
	require.NoError(t, err)
	require.Equal(t, 2, n)
	require.Equal(t, wire[:2*len(row)], batch)

	batch, n, err = f.ReceiveRawBatch('D', 1)
	require.NoError(t, err)
	require.Equal(t, 1, n)
	require.Equal(t, row, batch)

	frame, n, err := f.ReceiveRawBatch('D', len(wire))
	require.NoError(t, err)
	require.Equal(t, 1, n)
	require.Equal(t, ready, frame)
	msg, err := f.DecodeRaw(frame)
	require.NoError(t, err)
	require.Equal(t, &pgproto3.ReadyForQuery{TxStatus: 'I'}, msg)
}

func TestFrontendReceiveRawBatchLeavesPartialFrame(t *testing.T) {
	t.Parallel()

	row := []byte{'D', 0, 0, 0, 6, 0, 0}
	server := &interruptReader{}
	server.push(append(bytes.Clone(row), row[:5]...))
	f := pgproto3.NewFrontend(server, io.Discard)

	batch, n, err := f.ReceiveRawBatch('D', 4096)
	require.NoError(t, err)
	require.Equal(t, 1, n)
	require.Equal(t, row, batch)

	_, err = f.ReceiveRaw()
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	server.push(row[5:])
	msg, err := f.Receive()
	require.NoError(t, err)
	require.Empty(t, msg.(*pgproto3.DataRow).Values)
}

func TestFrontendReceiveRawDefersToInterruptedTypedReceive(t *testing.T) {
	t.Parallel()

	server := &interruptReader{}
	server.push([]byte{'Z', 0, 0, 0, 5})
	f := pgproto3.NewFrontend(server, io.Discard)
	_, err := f.Receive()
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	server.push([]byte{'I'})

	raw, n, err := f.ReceiveRawBatch('D', 4096)
	require.NoError(t, err)
	require.Zero(t, n)
	require.Nil(t, raw)

	msg, err := f.Receive()
	require.NoError(t, err)
	require.Equal(t, &pgproto3.ReadyForQuery{TxStatus: 'I'}, msg)
}

func TestFrontendReceiveRawDefersToActiveTracer(t *testing.T) {
	t.Parallel()

	wire := []byte{'Z', 0, 0, 0, 5, 'I'}
	f := pgproto3.NewFrontend(bytes.NewReader(wire), io.Discard)
	var trace bytes.Buffer
	f.Trace(&trace, pgproto3.TracerOptions{SuppressTimestamps: true})

	raw, err := f.ReceiveRaw()
	require.NoError(t, err)
	require.Nil(t, raw)

	msg, err := f.Receive()
	require.NoError(t, err)
	require.Equal(t, &pgproto3.ReadyForQuery{TxStatus: 'I'}, msg)
	require.Contains(t, trace.String(), "ReadyForQuery")
}

func TestFrontendReceiveRawLengthValidation(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		name string
		wire []byte
		err  string
	}{
		{"short header", []byte{'D', 0, 0, 0}, "unexpected EOF"},
		{"invalid length", []byte{'D', 0, 0, 0, 3}, "invalid message length"},
		{"negative length", []byte{'D', 0xff, 0xff, 0xff, 0xff}, "invalid message length"},
		{"body limit", []byte{'D', 0, 0, 0, 7}, "invalid body length"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := pgproto3.NewFrontend(bytes.NewReader(tt.wire), io.Discard)
			f.SetMaxBodyLen(2)
			_, err := f.ReceiveRaw()
			require.ErrorContains(t, err, tt.err)
		})
	}
}

func TestFrontendReceiveRawFrameLargerThanReadBuffer(t *testing.T) {
	t.Parallel()

	row, err := (&pgproto3.DataRow{Values: [][]byte{bytes.Repeat([]byte("x"), 256)}}).Encode(nil)
	require.NoError(t, err)
	f := pgproto3.NewFrontendWithReadBufferSize(bytes.NewReader(row), io.Discard, 32)
	raw, err := f.ReceiveRaw()
	require.NoError(t, err)
	require.Equal(t, row, raw)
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

	for _, mode := range []string{"decode_encode", "raw_batch"} {
		b.Run(mode, func(b *testing.B) {
			reader := bytes.NewReader(wire)
			f := pgproto3.NewFrontendWithReadBufferSize(reader, io.Discard, 32<<10)
			buf := make([]byte, 0, len(wire))
			b.ReportAllocs()
			b.SetBytes(int64(len(wire)))
			for b.Loop() {
				reader.Reset(wire)
				buf = buf[:0]
				for n := 0; n < rows; {
					if mode == "raw_batch" {
						frame, count, err := f.ReceiveRawBatch('D', 10<<10)
						if err != nil || count == 0 {
							b.Fatalf("receive batch: count=%d, err=%v", count, err)
						}
						buf = append(buf, frame...)
						n += count
					} else {
						msg, err := f.Receive()
						if err != nil {
							b.Fatal(err)
						}
						buf, err = msg.Encode(buf)
						if err != nil {
							b.Fatal(err)
						}
						n++
					}
				}
			}
			if !bytes.Equal(buf, wire) {
				b.Fatal("forwarded reply differs from input")
			}
		})
	}
}

func TestFrontendDecodeRawPreservesBufferedInput(t *testing.T) {
	t.Parallel()

	bindComplete := []byte{'2', 0, 0, 0, 4}
	ready := []byte{'Z', 0, 0, 0, 5, 'I'}
	f := pgproto3.NewFrontend(bytes.NewReader(append(bytes.Clone(bindComplete), ready...)), io.Discard)

	raw, err := f.ReceiveRaw()
	require.NoError(t, err)
	msg, err := f.DecodeRaw(raw)
	require.NoError(t, err)
	require.IsType(t, &pgproto3.BindComplete{}, msg)
	require.Equal(t, bindComplete, raw)

	msg, err = f.Receive()
	require.NoError(t, err)
	require.Equal(t, &pgproto3.ReadyForQuery{TxStatus: 'I'}, msg)
}

func TestFrontendDecodeRawPreservesInterruptedReceive(t *testing.T) {
	t.Parallel()

	server := &interruptReader{}
	server.push([]byte{'Z', 0, 0, 0, 5})
	f := pgproto3.NewFrontend(server, io.Discard)
	_, err := f.Receive()
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)

	_, err = f.DecodeRaw([]byte{'Z', 0, 0, 0, 4})
	require.Error(t, err)

	server.push([]byte{'I'})
	msg, err := f.Receive()
	require.NoError(t, err)
	require.Equal(t, &pgproto3.ReadyForQuery{TxStatus: 'I'}, msg)
}
