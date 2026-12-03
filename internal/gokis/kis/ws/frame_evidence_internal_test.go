package ws

import (
	"encoding/binary"
	"reflect"
	"testing"
)

func TestFrameEvidenceHandlesFragmentedHeadersAndPayloads(t *testing.T) {
	var wire []byte
	wire = append(wire, 0x81, 0x01, 'a')      // text
	wire = append(wire, 0x00, 0x00)           // empty continuation
	wire = append(wire, 0x82, 126, 0x00, 126) // 16-bit length
	wire = append(wire, make([]byte, 126)...)
	wire = append(wire, 0x89, 0x81, 0, 0, 0, 0, 'x') // masked header
	largeHeader := []byte{0x82, 127, 0, 0, 0, 0, 0, 0, 0, 0}
	binary.BigEndian.PutUint64(largeHeader[2:], 65536)
	wire = append(wire, largeHeader...)
	wire = append(wire, make([]byte, 65536)...)
	wire = append(wire, 0x88, 0x02, 0x03, 0xe8) // close
	for _, chunk := range []int{1, 3, 7, 4096} {
		var got []bool
		body := &frameEvidenceBody{headerSize: 2, observe: func(closed bool) { got = append(got, closed) }}
		for left := wire; len(left) > 0; {
			n := min(chunk, len(left))
			body.observeBytes(left[:n])
			left = left[n:]
		}
		want := []bool{false, false, false, false, false, true}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("chunk %d: frames=%v, want %v", chunk, got, want)
		}
	}
}
