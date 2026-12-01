package pgproto3

import (
	"encoding/binary"
	"fmt"
	"io"
)

// ReceiveRaw reads one backend frame without decoding its body. The frame
// includes the message type and length header. See [Frontend.ReceiveRawBatch]
// for the lifetime of the returned bytes and when to fall back to Receive.
func (f *Frontend) ReceiveRaw() ([]byte, error) {
	frame, _, err := f.ReceiveRawBatch(0, 0)
	return frame, err
}

// ReceiveRawBatch reads one backend frame and, if its type is batchType,
// includes consecutive complete frames of that type already in the read
// buffer. It never reads ahead to complete an additional frame. maxBatchBytes
// bounds the total bytes in a batch, but the first frame is always included.
// A nonpositive maxBatchBytes disables batching.
//
// The returned bytes include the headers and are valid only until the next
// receive call. Copy them if they need to be retained. Raw reads validate
// frame lengths but do not validate or decode message bodies.
//
// A nil slice with a nil error means the caller must use [Frontend.Receive]:
// wire tracing is active or a previous typed receive has a partial message.
func (f *Frontend) ReceiveRawBatch(batchType byte, maxBatchBytes int) ([]byte, int, error) {
	if f.tracer != nil || f.partialMsg {
		return nil, 0, nil
	}
	header, err := f.cr.peek(5)
	if err != nil {
		return nil, 0, translateEOFtoErrUnexpectedEOF(err)
	}
	first, err := f.rawFrameLength(header)
	if err != nil {
		return nil, 0, err
	}
	firstType := header[0]
	if _, err := f.cr.peek(first); err != nil {
		return nil, 0, translateEOFtoErrUnexpectedEOF(err)
	}
	end := f.cr.rp + first
	count := 1
	if firstType == batchType {
		for f.cr.wp-end >= 5 && end-f.cr.rp < maxBatchBytes {
			header := (*f.cr.buf)[end : end+5]
			if header[0] != batchType {
				break
			}
			n, err := f.rawFrameLength(header)
			if err != nil || n > f.cr.wp-end || n > maxBatchBytes-(end-f.cr.rp) {
				break
			}
			end += n
			count++
		}
	}
	start := f.cr.rp
	f.cr.rp = end
	return (*f.cr.buf)[start:end:end], count, nil
}

func (f *Frontend) rawFrameLength(header []byte) (int, error) {
	size := int(int32(binary.BigEndian.Uint32(header[1:5])))
	if size < 4 || size == int(^uint(0)>>1) {
		return 0, fmt.Errorf("invalid message length: %d", size)
	}
	if f.maxBodyLen > 0 && size-4 > f.maxBodyLen {
		return 0, &ExceededMaxBodyLenErr{f.maxBodyLen, size - 4}
	}
	return size + 1, nil
}

// DecodeRaw decodes a single complete backend frame without reading from the
// connection. For a batch, call it with one frame at a time. The message may
// reference frame and is valid only until the next receive or DecodeRaw call.
func (f *Frontend) DecodeRaw(frame []byte) (BackendMessage, error) {
	if len(frame) < 5 {
		return nil, io.ErrUnexpectedEOF
	}
	size, err := f.rawFrameLength(frame[:5])
	if err != nil {
		return nil, err
	}
	if size != len(frame) {
		return nil, fmt.Errorf("raw frame length is %d, want %d", len(frame), size)
	}
	// The complete frame fits in the temporary reader. Matching minBufSize
	// also keeps Next(0) from returning the borrowed frame to the buffer pool.
	savedReader := *f.cr
	savedBuffer := *savedReader.buf
	savedType, savedBodyLen, savedPartial := f.msgType, f.bodyLen, f.partialMsg
	defer func() {
		*savedReader.buf = savedBuffer
		*f.cr = savedReader
		f.msgType, f.bodyLen, f.partialMsg = savedType, savedBodyLen, savedPartial
	}()

	*savedReader.buf = frame
	*f.cr = chunkReader{buf: savedReader.buf, wp: len(frame), minBufSize: len(frame)}
	f.partialMsg = false
	return f.Receive()
}
