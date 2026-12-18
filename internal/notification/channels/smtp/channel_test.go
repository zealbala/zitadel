package smtp

import (
	"bufio"
	"context"
	"errors"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/zitadel/zitadel/internal/notification/messages"
)

// The relay accepts a message but never sends its final DATA response.
func TestHandleMessageStalledData(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	accepted := make(chan struct{})
	serverDone := make(chan error, 1)
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			serverDone <- err
			return
		}
		defer conn.Close()
		_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
		serverDone <- serveStalledData(conn, accepted)
	}()

	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	channel, err := InitChannel(ctx, &Config{
		SMTP: SMTP{Host: listener.Addr().String()},
		From: "sender@example.com",
	})
	if err != nil {
		t.Fatal(err)
	}
	defer channel.smtpClient.Close()
	result := make(chan error, 1)
	go func() {
		result <- channel.HandleMessage(&messages.Email{
			Recipients: []string{"recipient@example.com"},
			Subject:    "Test",
			Content:    "Test message",
		})
	}()
	select {
	case <-accepted:
	case err := <-serverDone:
		t.Fatalf("SMTP stub terminated before receiving DATA: %v", err)
	case <-ctx.Done():
		t.Fatal("SMTP stub did not receive DATA")
	}
	select {
	case err := <-result:
		var timeout net.Error
		if !errors.As(err, &timeout) || !timeout.Timeout() {
			t.Fatalf("expected a timeout from the stalled relay, got %v", err)
		}
		if ctx.Err() != nil {
			t.Fatal("delivery consumed the caller's entire deadline")
		}
	case <-ctx.Done():
		t.Fatal("delivery did not return before the caller's deadline")
	}
}

func serveStalledData(conn net.Conn, accepted chan<- struct{}) error {
	if _, err := io.WriteString(conn, "220 localhost ESMTP\r\n"); err != nil {
		return err
	}
	reader := bufio.NewReader(conn)
	for {
		line, err := reader.ReadString('\n')
		if err != nil {
			return err
		}
		switch {
		case strings.HasPrefix(line, "EHLO "), strings.HasPrefix(line, "HELO "), strings.HasPrefix(line, "MAIL FROM:"), strings.HasPrefix(line, "RCPT TO:"):
			_, err = io.WriteString(conn, "250 OK\r\n")
		case line == "DATA\r\n":
			_, err = io.WriteString(conn, "354 End with <CRLF>.<CRLF>\r\n")
			if err != nil {
				return err
			}
			for {
				line, err := reader.ReadString('\n')
				if err != nil {
					return err
				}
				if line == ".\r\n" {
					close(accepted)
					_, err = reader.ReadByte()
					return err
				}
			}
		default:
			_, err = io.WriteString(conn, "500 Unexpected command\r\n")
		}
		if err != nil {
			return err
		}
	}
}
