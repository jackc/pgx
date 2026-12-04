package pgproto3

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
)

const backendMessageHeaderLen = 5

// ErrRawReceiveUnavailable indicates that the pending message must be read with [Frontend.Receive].
var ErrRawReceiveUnavailable = errors.New("raw receive unavailable")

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

// MessageType returns the message's PostgreSQL wire type byte.
func (m *RawBackendMessage) MessageType() byte {
	return m.kind
}

// WireSize returns the byte length of the encoded message, including the header.
func (m *RawBackendMessage) WireSize() int {
	if m.reader != nil {
		return m.end - m.start
	}
	return backendMessageHeaderLen + len(m.body)
}

// ReceiveRaw reads one backend message without decoding its body.
// It returns a *RawBackendMessage.
// The message borrows frontend storage until the next call to Receive, PeekMessageType, or ReceiveRaw.
// Encode appends the original type, length, and body.
//
// If the next message is an authentication message, tracing is active, or Receive has a partial
// message, ReceiveRaw returns [ErrRawReceiveUnavailable] without consuming the pending message.
func (f *Frontend) ReceiveRaw() (BackendMessage, error) {
	if f.tracer != nil || f.partialMsg {
		return nil, ErrRawReceiveUnavailable
	}
	cr := f.cr
	header, err := cr.peek(backendMessageHeaderLen)
	if err != nil {
		return nil, translateEOFtoErrUnexpectedEOF(err)
	}
	kind := header[0]
	if kind == 'R' {
		return nil, ErrRawReceiveUnavailable
	}
	size, err := f.rawMessageSize(header)
	if err != nil {
		return nil, err
	}
	if _, err := cr.Next(size); err != nil {
		return nil, translateEOFtoErrUnexpectedEOF(err)
	}

	if f.rawMessage == nil {
		f.rawMessage = &RawBackendMessage{}
	}
	*f.rawMessage = RawBackendMessage{reader: cr, start: cr.rp - size, end: cr.rp, kind: kind}
	return f.rawMessage, nil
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
