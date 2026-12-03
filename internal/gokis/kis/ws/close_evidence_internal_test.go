package ws

import (
	"bufio"
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
)

type closeTestApproval struct{}

func (closeTestApproval) ApprovalKey(context.Context) (string, error) { return "k", nil }
func (closeTestApproval) Reissue(context.Context) (string, error)     { return "k", nil }

type captureConnection struct {
	http.ResponseWriter
	connections chan<- net.Conn
}

func (w captureConnection) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	conn, buffer, err := w.ResponseWriter.(http.Hijacker).Hijack()
	if err == nil {
		w.connections <- conn
	}
	return conn, buffer, err
}

func TestCloseEvidenceWhileSocketWriteBlocked(t *testing.T) {
	accepted := make(chan *websocket.Conn, 1)
	connections := make(chan net.Conn, 1)
	serverDone := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		socket, err := websocket.Accept(captureConnection{w, connections}, r, &websocket.AcceptOptions{InsecureSkipVerify: true})
		if err != nil {
			return
		}
		defer socket.CloseNow()
		accepted <- socket
		<-serverDone // deliberately do not read the client's large write
	}))
	defer server.Close()
	dialer := DialerFunc(func(ctx context.Context, _ string) (Transport, error) {
		return NewDialer().Dial(ctx, "ws://"+strings.TrimPrefix(server.URL, "http://"))
	})
	conn, err := Dial(context.Background(), Config{Endpoint: EndpointVTS, Approval: closeTestApproval{}, Dialer: dialer})
	if err != nil {
		close(serverDone)
		t.Fatal(err)
	}
	<-accepted
	raw := <-connections
	writeCtx, cancelWrite := context.WithCancel(context.Background())
	writeDone := make(chan error, 1)
	go func() { writeDone <- conn.write(writeCtx, conn.currentTransport(), make([]byte, 16<<20)) }()
	defer func() {
		cancelWrite()
		<-writeDone
		_ = conn.Close()
		close(serverDone)
	}()
	// The server is not reading; allow the client's socket buffer to fill.
	time.Sleep(50 * time.Millisecond)
	select {
	case err := <-writeDone:
		writeDone <- err
		t.Fatal("client write did not block")
	default:
	}
	// Send a close frame without starting a server-side reader that would
	// consume and unblock the client's outstanding large write.
	if _, err := raw.Write([]byte{0x88, 0x02, 0x03, 0xe8}); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if connected, _ := conn.ConnectionEvidence(); !connected {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("close frame was received while the socket write was blocked, but evidence remained connected")
}
