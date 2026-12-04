package engine

import (
	"bufio"
	"fmt"
	"net"
	"strings"
	"testing"
	"time"
)

func TestSMTPReportsWhichStageRejectedDelivery(t *testing.T) {
	for _, tc := range []struct{ stage, want string }{
		{"GREETING", "SMTP greeting"},
		{"MAIL", "SMTP sender"},
		{"RCPT", "SMTP recipient"},
		{"DATA", "SMTP DATA"},
		{"COMMIT", "SMTP acceptance"},
	} {
		t.Run(tc.stage, func(t *testing.T) {
			e := securityEngine(t)
			t.Cleanup(e.cancel)
			manager, accepted := replyTestSMTP(t, tc.stage)
			manager.engine = e
			err := manager.deliverEmail(t.Context(), replyTestEmail())
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("SMTP error = %v, want %q", err, tc.want)
			}
			if <-accepted || e.GetState().Stats["emails_sent"] != 0 {
				t.Fatal("rejected message was counted as delivered")
			}
		})
	}
}

func TestSMTPAcceptanceRemainsSuccessfulWhenQuitDisconnects(t *testing.T) {
	e := securityEngine(t)
	t.Cleanup(e.cancel)
	manager, accepted := replyTestSMTP(t, "QUIT")
	manager.engine = e
	e.state.Stats = nil
	if err := manager.deliverEmail(t.Context(), replyTestEmail()); err != nil {
		t.Fatalf("server accepted DATA before disconnect: %v", err)
	}
	if !<-accepted || e.GetState().Stats["emails_sent"] != 1 {
		t.Fatal("accepted message was not counted as delivered")
	}
}

func replyTestEmail() EmailPayload {
	return EmailPayload{From: "sender@example.test", To: []string{"receiver@example.test"}, Subject: "Test delivery", Body: "Fixture body"}
}

func replyTestSMTP(t *testing.T, refuse string) (*MailManager, <-chan bool) {
	t.Helper()
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	outcome := make(chan bool, 1)
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			outcome <- false
			return
		}
		defer conn.Close()
		_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
		outcome <- replyTestSMTPConversation(conn, refuse)
	}()
	config := &MailConfig{SMTPHostname: "127.0.0.1", SMTPPort: listener.Addr().(*net.TCPAddr).Port, TLSMode: "none", TimeoutSeconds: 4}
	return &MailManager{config: config}, outcome
}

func replyTestSMTPConversation(conn net.Conn, refuse string) bool {
	if refuse == "GREETING" {
		_, _ = fmt.Fprint(conn, "554 not available\r\n")
		return false
	}
	_, _ = fmt.Fprint(conn, "220 fixture ready\r\n")
	r := bufio.NewReader(conn)
	for {
		line, err := r.ReadString('\n')
		if err != nil {
			return false
		}
		verb, _, _ := strings.Cut(strings.TrimSpace(line), " ")
		if verb == refuse {
			_, _ = fmt.Fprint(conn, "550 rejected for test\r\n")
			return false
		}
		if verb == "DATA" {
			return replyTestSMTPData(conn, r, refuse)
		}
		_, _ = fmt.Fprint(conn, "250 ok\r\n")
	}
}

func replyTestSMTPData(conn net.Conn, r *bufio.Reader, refuse string) bool {
	_, _ = fmt.Fprint(conn, "354 send message\r\n")
	for {
		line, err := r.ReadString('\n')
		if err != nil {
			return false
		}
		if line == ".\r\n" {
			break
		}
	}
	if refuse == "COMMIT" {
		_, _ = fmt.Fprint(conn, "554 message rejected\r\n")
		return false
	}
	_, _ = fmt.Fprint(conn, "250 accepted\r\n")
	line, err := r.ReadString('\n')
	return err == nil && line == "QUIT\r\n"
}
