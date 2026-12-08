package module

import (
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"strconv"

	"github.com/logoscore/logos-golang-module-core/pkg/coretls"
	amqp "github.com/rabbitmq/amqp091-go"
)

// Core's broker, as a module reaches it (docs: deployment, How modules reach
// core): on core's own network, plain AMQP to RabbitMQ; from another host,
// AMQP over TLS to core's front, which takes it on 5671 with the same
// certificate as its HTTPS, trusted as the module trusts that
// (coretls: LOGOS_CORE_CA_FILE, LOGOS_CORE_CERT_SHA256, LOGOS_CORE_TLS_INSECURE).
const (
	EnvRabbitMQHost     = "RABBITMQ_HOST"
	EnvRabbitMQPort     = "RABBITMQ_PORT"
	EnvRabbitMQUser     = "RABBITMQ_USER"
	EnvRabbitMQPassword = "RABBITMQ_PASSWORD"
	EnvRabbitMQVHost    = "RABBITMQ_VHOST"
	// EnvRabbitMQTLS, true: AMQP over TLS (amqps), port 5671 unless
	// RABBITMQ_PORT says another.
	EnvRabbitMQTLS = "RABBITMQ_TLS"
)

// BrokerURL is core's broker's URL from the environment (lookup reads it;
// nil is os.LookupEnv): RABBITMQ_HOST (localhost), RABBITMQ_PORT (5672, or
// 5671 with TLS), RABBITMQ_USER (logos, core's RABBITMQ_DEFAULT_USER),
// RABBITMQ_PASSWORD (required: core's RABBITMQ_DEFAULT_PASS),
// RABBITMQ_VHOST (/) and RABBITMQ_TLS (true for amqps). Run dials an amqps
// URL trusting core's certificate as coretls says.
func BrokerURL(lookup func(string) (string, bool)) (string, error) {
	if lookup == nil {
		lookup = os.LookupEnv
	}
	get := func(key, def string) string {
		if v, ok := lookup(key); ok && v != "" {
			return v
		}
		return def
	}
	password := get(EnvRabbitMQPassword, "")
	if password == "" {
		return "", errors.New(EnvRabbitMQPassword + " is required: core's broker password (logos-core's RABBITMQ_DEFAULT_PASS)")
	}
	tls := false
	if v := get(EnvRabbitMQTLS, ""); v != "" {
		var err error
		if tls, err = strconv.ParseBool(v); err != nil {
			return "", fmt.Errorf("%s is true or false, not %q", EnvRabbitMQTLS, v)
		}
	}
	scheme, port := "amqp", "5672"
	if tls {
		scheme, port = "amqps", "5671"
	}
	u := url.URL{
		Scheme: scheme,
		User:   url.UserPassword(get(EnvRabbitMQUser, "logos"), password),
		Host:   net.JoinHostPort(get(EnvRabbitMQHost, "localhost"), get(EnvRabbitMQPort, port)),
		// amqp091 takes the vhost from the path minus its leading "/", so the
		// default "/" vhost becomes the path "//".
		Path: "/" + get(EnvRabbitMQVHost, "/"),
	}
	return u.String(), nil
}

// dialBroker opens a connection to the broker at rawURL: an amqps one
// trusting core's certificate as the environment says (coretls), the
// system's trust when it says nothing.
func dialBroker(rawURL string) (*amqp.Connection, error) {
	u, err := url.Parse(rawURL)
	if err != nil || u.Scheme != "amqps" {
		return amqp.Dial(rawURL)
	}
	c, err := coretls.FromEnv(nil)
	if err != nil {
		return nil, err
	}
	tc, err := c.TLS()
	if err != nil {
		return nil, err
	}
	if tc == nil {
		return amqp.Dial(rawURL)
	}
	return amqp.DialTLS(rawURL, tc)
}
