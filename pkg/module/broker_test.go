package module

import (
	"crypto/tls"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/logoscore/logos-golang-module-core/pkg/coretls"
)

func lookupOf(env map[string]string) func(string) (string, bool) {
	return func(k string) (string, bool) { v, ok := env[k]; return v, ok }
}

// The broker's URL from the environment: plain AMQP on core's network,
// amqps on 5671 with RABBITMQ_TLS; the password required.
func TestBrokerURL(t *testing.T) {
	for _, c := range []struct {
		env  map[string]string
		want string
	}{
		{map[string]string{"RABBITMQ_PASSWORD": "p@ss"}, "amqp://logos:p%40ss@localhost:5672//"},
		{map[string]string{"RABBITMQ_PASSWORD": "pw", "RABBITMQ_HOST": "rabbitmq", "RABBITMQ_USER": "ops", "RABBITMQ_VHOST": "logos"},
			"amqp://ops:pw@rabbitmq:5672/logos"},
		{map[string]string{"RABBITMQ_PASSWORD": "pw", "RABBITMQ_HOST": "core.example", "RABBITMQ_TLS": "true"}, "amqps://logos:pw@core.example:5671//"},
		{map[string]string{"RABBITMQ_PASSWORD": "pw", "RABBITMQ_TLS": "1", "RABBITMQ_PORT": "443"}, "amqps://logos:pw@localhost:443//"},
		{map[string]string{"RABBITMQ_PASSWORD": "pw", "RABBITMQ_TLS": "false"}, "amqp://logos:pw@localhost:5672//"},
	} {
		got, err := BrokerURL(lookupOf(c.env))
		if err != nil || got != c.want {
			t.Errorf("%v: %q %v, want %q", c.env, got, err, c.want)
		}
	}
	if _, err := BrokerURL(lookupOf(map[string]string{})); err == nil || !strings.Contains(err.Error(), "RABBITMQ_PASSWORD") {
		t.Errorf("no password: %v", err)
	}
	if _, err := BrokerURL(lookupOf(map[string]string{"RABBITMQ_PASSWORD": "pw", "RABBITMQ_TLS": "yes please"})); err == nil {
		t.Error("a RABBITMQ_TLS that does not read was taken")
	}
}

// An amqps broker is dialed trusting core's certificate as the environment
// says: the pinned one is taken, another refused before any AMQP.
func TestDialBrokerTrustsCoresCertificate(t *testing.T) {
	// A listener that completes TLS with a test certificate, then closes.
	srv := httptest.NewTLSServer(http.NotFoundHandler())
	defer srv.Close()
	ln, err := tls.Listen("tcp", "127.0.0.1:0", srv.TLS)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			_ = c.(*tls.Conn).Handshake()
			_ = c.Close()
		}
	}()
	url := "amqps://logos:pw@" + ln.Addr().String() + "/"
	t.Setenv(coretls.EnvCertSHA256, coretls.Fingerprint(srv.Certificate().Raw))
	_, err = dialBroker(url)
	if err == nil || strings.Contains(err.Error(), "certificate") {
		// Past TLS the listener closes: the dial fails there, not before.
		t.Fatalf("the pinned certificate: %v", err)
	}
	t.Setenv(coretls.EnvCertSHA256, strings.Repeat("AB:", 31)+"AB")
	if _, err := dialBroker(url); err == nil || !strings.Contains(err.Error(), "certificate") {
		t.Fatalf("another certificate: %v", err)
	}
}
