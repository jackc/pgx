package pgproto3

import (
	"encoding/binary"
	"fmt"
	"io"
	"math"
)

const backendMessageHeaderLen = 5

// ReceiveRaw reads a single backend message, including the message type and length header.
// See [Frontend.ReceiveRawBatch] for the lifetime of the returned bytes and when to use [Frontend.Receive].
func (f *Frontend) ReceiveRaw() ([]byte, error) {
	raw, _, err := f.ReceiveRawBatch(0, 0)
	return raw, err
}

// ReceiveRawBatch reads one backend message. If its type is batchType, it also returns consecutive complete messages of
// the same type already in the read buffer. maxBatchBytes limits the total bytes returned, except that the first message
// is always included. A nonpositive maxBatchBytes disables batching.
//
// The returned bytes include each message's type and length header and are valid only until the next receive call.
// The message bodies are returned without decoding or validation.
//
// If tracing is active or a previous call to [Frontend.Receive] left a partial message, ReceiveRawBatch returns nil
// bytes, zero count, and a nil error without consuming any input. Call [Frontend.Receive] in that case.
func (f *Frontend) ReceiveRawBatch(batchType byte, maxBatchBytes int) ([]byte, int, error) {
	if f.tracer != nil || f.partialMsg {
		return nil, 0, nil
	}
	cr := f.cr
	header, err := cr.peek(backendMessageHeaderLen)
	if err != nil {
		return nil, 0, translateEOFtoErrUnexpectedEOF(err)
	}
	firstLen, err := f.rawMessageSize(header)
	if err != nil {
		return nil, 0, err
	}
	firstType := header[0]
	if _, err := cr.peek(firstLen); err != nil {
		return nil, 0, translateEOFtoErrUnexpectedEOF(err)
	}
	start := cr.rp
	end := start + firstLen
	count := 1
	if firstType == batchType {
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

// DecodeRawMessage decodes a single complete backend message, including its type and length header.
// The returned message may reference src and is valid only until the next receive or DecodeRawMessage call.
func (f *Frontend) DecodeRawMessage(src []byte) (BackendMessage, error) {
	if len(src) < backendMessageHeaderLen {
		return nil, io.ErrUnexpectedEOF
	}
	size, err := f.rawMessageSize(src[:backendMessageHeaderLen])
	if err != nil {
		return nil, err
	}
	if size != len(src) {
		return nil, fmt.Errorf("raw message length is %d, want %d", len(src), size)
	}
	// Match minBufSize to the message length so a zero-length body cannot return the borrowed bytes to the buffer pool.
	savedReader := *f.cr
	savedBuffer := *savedReader.buf
	savedType, savedBodyLen, savedPartial := f.msgType, f.bodyLen, f.partialMsg
	defer func() {
		*savedReader.buf = savedBuffer
		*f.cr = savedReader
		f.msgType, f.bodyLen, f.partialMsg = savedType, savedBodyLen, savedPartial
	}()

	*savedReader.buf = src
	*f.cr = chunkReader{buf: savedReader.buf, wp: len(src), minBufSize: len(src)}
	f.partialMsg = false
	return f.Receive()
}
