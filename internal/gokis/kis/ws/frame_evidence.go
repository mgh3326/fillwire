package ws

import (
	"encoding/binary"
	"io"
	"net/http"
)

// frameEvidenceTransport wraps only the upgraded response body. It observes
// frame boundaries before the websocket library handles control frames; it
// does not interpret payloads or change the bytes the library receives.
type frameEvidenceTransport struct {
	next    http.RoundTripper
	observe func(bool)
}

func (t frameEvidenceTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := t.next.RoundTrip(req)
	if err == nil && resp.StatusCode == http.StatusSwitchingProtocols {
		if body, ok := resp.Body.(io.ReadWriteCloser); ok {
			resp.Body = &frameEvidenceBody{ReadWriteCloser: body, observe: t.observe, headerSize: 2}
		}
	}
	return resp, err
}

type frameEvidenceBody struct {
	io.ReadWriteCloser
	observe        func(bool)
	header         [14]byte
	headerRead     int
	headerSize     int
	remaining      uint64
	opcode         byte
	readingPayload bool
}

func (b *frameEvidenceBody) Read(p []byte) (int, error) {
	n, err := b.ReadWriteCloser.Read(p)
	b.observeBytes(p[:n])
	return n, err
}

func (b *frameEvidenceBody) observeBytes(p []byte) {
	for len(p) > 0 {
		if b.readingPayload {
			consumed := uint64(len(p))
			if consumed > b.remaining {
				consumed = b.remaining
			}
			p = p[int(consumed):]
			b.remaining -= consumed
			if b.remaining == 0 {
				b.readingPayload = false
				b.observe(b.opcode == 8)
			}
			continue
		}
		n := copy(b.header[b.headerRead:b.headerSize], p)
		b.headerRead += n
		p = p[n:]
		if b.headerRead != b.headerSize {
			continue
		}
		if b.headerSize == 2 {
			b.opcode = b.header[0] & 0x0f
			switch b.header[1] & 0x7f {
			case 126:
				b.headerSize += 2
			case 127:
				b.headerSize += 8
			}
			if b.header[1]&0x80 != 0 {
				b.headerSize += 4
			}
			if b.headerRead != b.headerSize {
				continue
			}
		}
		switch size := b.header[1] & 0x7f; size {
		case 126:
			b.remaining = uint64(binary.BigEndian.Uint16(b.header[2:4]))
		case 127:
			b.remaining = binary.BigEndian.Uint64(b.header[2:10])
		default:
			b.remaining = uint64(size)
		}
		b.headerRead, b.headerSize = 0, 2
		if b.remaining == 0 {
			b.observe(b.opcode == 8)
		} else {
			b.readingPayload = true
		}
	}
}
