package pgproto3

import (
	"encoding/binary"
	"fmt"
	"math"
	"slices"
)

const backendMessageHeaderLen = 5

// PeekMessageType returns the type of the next backend message without consuming it. If Receive has already read
// part of a message, PeekMessageType returns the type of that message. The peek may read from the connection to fill
// the read buffer.
func (f *Frontend) PeekMessageType() (byte, error) {
	if f.partialMsg {
		return f.msgType, nil
	}
	header, err := f.cr.peek(backendMessageHeaderLen)
	if err != nil {
		return 0, translateEOFtoErrUnexpectedEOF(err)
	}
	return header[0], nil
}

// RawBackendMessage is one PostgreSQL backend message with an undecoded body.
type RawBackendMessage struct {
	reader     *chunkReader
	start, end int
	kind       byte
	body       []byte
}

func (*RawBackendMessage) Backend() {}

// Decode stores the undecoded body for this message's existing type.
func (m *RawBackendMessage) Decode(body []byte) error {
	if m.kind == 0 {
		return fmt.Errorf("raw backend message type is unset")
	}
	m.reader = nil
	m.body = body
	return nil
}

// Encode appends the backend message to dst.
func (m *RawBackendMessage) Encode(dst []byte) ([]byte, error) {
	if m.reader != nil {
		return append(dst, (*m.reader.buf)[m.start:m.end]...), nil
	}
	if m.kind == 0 {
		return nil, fmt.Errorf("raw backend message type is unset")
	}
	dst, sp := beginMessage(dst, m.kind)
	dst = append(dst, m.body...)
	return finishMessage(dst, sp)
}

// WireSize returns the byte length of the encoded message, including the header.
func (m *RawBackendMessage) WireSize() int {
	if m.reader != nil {
		return m.end - m.start
	}
	return backendMessageHeaderLen + len(m.body)
}

// RawDataRow is a DataRow whose column data has not been decoded.
type RawDataRow RawBackendMessage

// Backend identifies this message as sendable by the PostgreSQL backend.
func (*RawDataRow) Backend() {}

// Decode stores the DataRow body without decoding its columns.
func (m *RawDataRow) Decode(body []byte) error {
	raw := (*RawBackendMessage)(m)
	raw.kind = DataRowMessageType
	return raw.Decode(body)
}

// Encode appends the DataRow, including its type and length header, to dst.
func (m *RawDataRow) Encode(dst []byte) ([]byte, error) {
	return (*RawBackendMessage)(m).Encode(dst)
}

// WireSize returns the byte length of the encoded DataRow, including the header.
func (m *RawDataRow) WireSize() int {
	return (*RawBackendMessage)(m).WireSize()
}

func (m *RawBackendMessage) asBackendMessage() BackendMessage {
	if m.kind == DataRowMessageType {
		return (*RawDataRow)(m)
	}
	return m
}

type rawBackendMessageBatch struct {
	single       RawBackendMessage
	singleResult [1]BackendMessage
	raw          []RawBackendMessage
	messages     []BackendMessage
}

// ReceiveRawBatch reads consecutive complete backend messages of the given type. It may read from the connection to
// complete the first message. Additional messages must already be in the read buffer and fit within maxBatchBytes.
// The first message is included even if it exceeds maxBatchBytes. A nonpositive maxBatchBytes disables batching.
//
// DataRows are returned as *RawDataRow. Other types are returned as *RawBackendMessage. The slice and
// its messages borrow frontend storage until the next call to Receive, PeekMessageType, or ReceiveRawBatch.
// Encode appends each message's original type, length, and undecoded body.
//
// If the next message has a different type, the caller requested authentication messages ('R'), tracing is active,
// or Receive has a partial message, ReceiveRawBatch returns a nil slice and nil error without consuming
// the pending message. Call [Frontend.Receive] in that case.
func (f *Frontend) ReceiveRawBatch(batchType byte, maxBatchBytes int) ([]BackendMessage, error) {
	if batchType == 'R' || f.tracer != nil || f.partialMsg {
		return nil, nil
	}
	cr := f.cr
	header, err := cr.peek(backendMessageHeaderLen)
	if err != nil {
		return nil, translateEOFtoErrUnexpectedEOF(err)
	}
	if header[0] != batchType {
		return nil, nil
	}
	firstLen, err := f.rawMessageSize(header)
	if err != nil {
		return nil, err
	}
	if _, err := cr.peek(firstLen); err != nil {
		return nil, translateEOFtoErrUnexpectedEOF(err)
	}

	if f.rawBatch == nil {
		f.rawBatch = &rawBackendMessageBatch{}
	}
	batch := f.rawBatch
	start := cr.rp
	end := start + firstLen
	if cr.wp-end < backendMessageHeaderLen || firstLen >= maxBatchBytes || (*cr.buf)[end] != batchType {
		batch.single = RawBackendMessage{reader: cr, start: start, end: end, kind: batchType}
		batch.singleResult[0] = batch.single.asBackendMessage()
		cr.rp = end
		return batch.singleResult[:], nil
	}

	batch.single.body = nil
	clear(batch.raw)
	batch.raw = append(batch.raw[:0], RawBackendMessage{reader: cr, start: start, end: end, kind: batchType})
	for cr.wp-end >= backendMessageHeaderLen && end-start < maxBatchBytes {
		header := (*cr.buf)[end : end+backendMessageHeaderLen]
		if header[0] != batchType {
			break
		}
		n, err := f.rawMessageSize(header)
		if err != nil || n > cr.wp-end || n > maxBatchBytes-(end-start) {
			break
		}
		batch.raw = append(batch.raw, RawBackendMessage{reader: cr, start: end, end: end + n, kind: batchType})
		end += n
	}
	clear(batch.messages)
	batch.messages = slices.Grow(batch.messages[:0], len(batch.raw))[:len(batch.raw)]
	for i := range batch.raw {
		batch.messages[i] = batch.raw[i].asBackendMessage()
	}
	cr.rp = end
	return batch.messages, nil
}

func (f *Frontend) rawMessageSize(header []byte) (int, error) {
	// The wire length excludes the type byte. Adding it can overflow on 32-bit platforms.
	length := int(int32(binary.BigEndian.Uint32(header[1:])))
	if length < 4 || length == math.MaxInt {
		return 0, fmt.Errorf("invalid message length: %d", length)
	}

	bodyLen := length - 4
	if f.maxBodyLen > 0 && bodyLen > f.maxBodyLen {
		return 0, &ExceededMaxBodyLenErr{MaxExpectedBodyLen: f.maxBodyLen, ActualBodyLen: bodyLen}
	}
	return length + 1, nil
}
