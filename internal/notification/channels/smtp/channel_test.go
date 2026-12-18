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
		serverDone <- serveData(conn, accepted, true)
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

// Normal SMTP delivery should still complete when the relay acknowledges DATA.
func TestHandleMessageAcknowledgedData(t *testing.T) {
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
		serverDone <- serveData(conn, accepted, false)
	}()

	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	channel, err := InitChannel(ctx, &Config{
		SMTP: SMTP{Host: listener.Addr().String()},
		From: "sender@example.com",
	})
	if err != nil {
		t.Fatal(err)
	}
	defer channel.smtpClient.Close()
	if err := channel.HandleMessage(&messages.Email{
		Recipients: []string{"recipient@example.com"},
		Subject:    "Test",
		Content:    "Test message",
	}); err != nil {
		t.Fatalf("normal SMTP delivery failed: %v", err)
	}
	select {
	case <-accepted:
	default:
		t.Fatal("relay did not receive DATA")
	}
	if err := <-serverDone; err != nil {
		t.Fatalf("SMTP stub failed: %v", err)
	}
}

// The socket deadline must apply before the SMTP greeting as well as to DATA.
func TestInitChannelStalledGreeting(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	serverDone := make(chan struct{})
	go func() {
		defer close(serverDone)
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
		// Never send the SMTP greeting; wait until the client closes the socket.
		_, _ = io.Copy(io.Discard, conn)
	}()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	channel, err := InitChannel(ctx, &Config{SMTP: SMTP{Host: listener.Addr().String()}})
	if channel != nil {
		channel.smtpClient.Close()
	}
	var timeout net.Error
	if !errors.As(err, &timeout) || !timeout.Timeout() {
		t.Fatalf("expected a timeout waiting for the SMTP greeting, got %v", err)
	}
	if ctx.Err() != nil {
		t.Fatal("connection consumed the caller's entire deadline")
	}
	select {
	case <-serverDone:
	case <-ctx.Done():
		t.Fatal("client did not close stalled connection")
	}
}

func serveData(conn net.Conn, accepted chan<- struct{}, stall bool) error {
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
					if stall {
						_, err = reader.ReadByte()
						return err
					}
					_, err = io.WriteString(conn, "250 Queued\r\n")
					if err != nil {
						return err
					}
					break
				}
			}
		case line == "QUIT\r\n":
			_, err = io.WriteString(conn, "221 Bye\r\n")
			return err
		default:
			_, err = io.WriteString(conn, "500 Unexpected command\r\n")
		}
		if err != nil {
			return err
		}
	}
}
