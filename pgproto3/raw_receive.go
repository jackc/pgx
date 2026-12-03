package pgproto3

import (
	"encoding/binary"
	"fmt"
	"math"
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

// ReceiveRawBatch reads consecutive complete backend messages of the given type. It may read from the connection to
// complete the first message. Additional messages must already be in the read buffer and fit within maxBatchBytes.
// The first message is included even if it exceeds maxBatchBytes. A nonpositive maxBatchBytes disables batching.
//
// The returned bytes include each message's type and length header. The message bodies are returned without decoding
// or validation. The bytes are valid only until the next call to Receive, PeekMessageType, or ReceiveRawBatch.
//
// If the next message has a different type, the caller requested authentication messages ('R'), tracing is active,
// or Receive has a partial message, ReceiveRawBatch returns nil bytes, zero count, and a nil error without consuming
// the pending message. Call [Frontend.Receive] in that case.
func (f *Frontend) ReceiveRawBatch(batchType byte, maxBatchBytes int) ([]byte, int, error) {
	if batchType == 'R' || f.tracer != nil || f.partialMsg {
		return nil, 0, nil
	}
	cr := f.cr
	header, err := cr.peek(backendMessageHeaderLen)
	if err != nil {
		return nil, 0, translateEOFtoErrUnexpectedEOF(err)
	}
	if header[0] != batchType {
		return nil, 0, nil
	}
	firstLen, err := f.rawMessageSize(header)
	if err != nil {
		return nil, 0, err
	}
	if _, err := cr.peek(firstLen); err != nil {
		return nil, 0, translateEOFtoErrUnexpectedEOF(err)
	}
	start := cr.rp
	end := start + firstLen
	count := 1
	for cr.wp-end >= backendMessageHeaderLen && end-start < maxBatchBytes {
		header := (*cr.buf)[end : end+backendMessageHeaderLen]
		if header[0] != batchType {
			break
		}
		n, err := f.rawMessageSize(header)
		if err != nil || n > cr.wp-end || n > maxBatchBytes-(end-start) {
			break
		}
		end += n
		count++
	}
	cr.rp = end
	return (*cr.buf)[start:end:end], count, nil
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
