package lifecycle

import (
	"context"
	"testing"

	protocol "github.com/logoscore/logos-golang-protocol/protocol"
)

// Every register keeps the secret core's reply gives: the instance's
// requests to core's module endpoints carry its latest.
func TestRegisterKeepsTheLinkSecret(t *testing.T) {
	secret := "first"
	fp := &fakePublisher{replyFn: func(req protocol.Envelope) (protocol.ReplyEnvelope, error) {
		return okReply(t, req, registerReply{Instance: "http-1", Registered: true, LinkSecret: secret}), nil
	}}
	c := NewClient(fp, testIdentity())
	t.Cleanup(func() { SetLinkSecret("http-1", "") })
	if _, err := c.Register(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := LinkSecret("http-1"); got != "first" {
		t.Fatalf("secret %q", got)
	}
	secret = "second"
	if _, err := c.Register(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := LinkSecret("http-1"); got != "second" {
		t.Fatalf("after a register again: %q", got)
	}
	if got := LinkSecret("other"); got != "" {
		t.Fatalf("another instance's: %q", got)
	}
}
