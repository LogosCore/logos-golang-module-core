package logstream

import (
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"testing"
	"time"

	"github.com/logoscore/logos-golang-protocol/protocol"
)

// Attrs builds what a log record's attrs would be: groups nested, values as
// the JSON handler writes them, the budget kept; a recipient made of them
// passes the protocol's checks.
func TestAttrs(t *testing.T) {
	if Attrs() != nil || Attrs(slog.Group("empty")) != nil {
		t.Fatal("no attrs: not nil")
	}
	got := Attrs(
		slog.String("method", "GET"),
		slog.Int("n", 3),
		slog.Duration("took", 2*time.Second),
		slog.Any("err", errors.New("boom")),
		slog.Group("headers", slog.String("Accept", "*/*"), slog.Group("", slog.String("Inlined", "yes"))),
		slog.Any("list", []string{"a", "b"}),
	)
	b, err := json.Marshal(got)
	if err != nil {
		t.Fatal(err)
	}
	var round map[string]any
	_ = json.Unmarshal(b, &round)
	want := map[string]any{"method": "GET", "n": 3.0, "took": 2e9, "err": "boom",
		"headers": map[string]any{"Accept": "*/*", "Inlined": "yes"}, "list": []any{"a", "b"}}
	if !reflect.DeepEqual(round, want) {
		t.Fatalf("attrs: %s", b)
	}
	if err := (protocol.DistributionRecipient{Details: round}).Validate(); err != nil {
		t.Fatalf("as a recipient's details: %v", err)
	}

	// At most MaxLogAttrs values, in order.
	var many []slog.Attr
	for i := range protocol.MaxLogAttrs + 5 {
		many = append(many, slog.String(fmt.Sprintf("k%03d", i), "v"))
	}
	if n := len(Attrs(many...)); n != protocol.MaxLogAttrs {
		t.Fatalf("%d values", n)
	}
	if a := Attrs(many...); a["k000"] != "v" || a[fmt.Sprintf("k%03d", protocol.MaxLogAttrs)] != nil {
		t.Fatal("not the first ones kept")
	}
}
