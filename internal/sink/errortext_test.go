package sink

import (
	"strings"
	"testing"
	"time"

	"go.k6.io/k6/v2/metrics"
)

func TestStatusMessageWithError(t *testing.T) {
	long := strings.Repeat("é", 400)
	cases := []struct {
		name string
		view rowView
		want string
	}{
		{"dns failure", rowView{tags: map[string]string{"status": "0", "error_code": "1101", "error": "lookup: no such host"}},
			"error_code=1101 lookup: no such host"},
		{"query string removed", rowView{tags: map[string]string{"error_code": "1212", "error": `Get "http://127.0.0.1:9/api?token=abc": connection refused`}},
			`error_code=1212 Get "http://127.0.0.1:9/api": connection refused`},
		{"fragment removed", rowView{tags: map[string]string{"error_code": "1000", "error": `Get "https://a.example/cb#token=abc": EOF`}},
			`error_code=1000 Get "https://a.example/cb": EOF`},
		{"credentials removed", rowView{tags: map[string]string{"error_code": "1000", "error": `Get "HTTPS://qa:p@ss@a.example/v1": auth Bearer abc.def: EOF`}},
			`error_code=1000 Get "HTTPS://a.example/v1": auth Bearer [REDACTED] EOF`},
		{"single quotes do not end a URL", rowView{tags: map[string]string{"error_code": "1000", "error": `Get "https://q'a:p'w@a.example/o'b?k='abc'&t=xyz": EOF`}},
			`error_code=1000 Get "https://a.example/o'b": EOF`},
		{"quoted URL with a space and an escaped quote", rowView{tags: map[string]string{"error_code": "1020", "error": `parse "https://q a:p\"w@a.example/b?k=x y\"z&token=abc": invalid`}},
			`error_code=1020 parse "https://a.example/b": invalid`},
		{"unquoted URL keeps the text after it", rowView{tags: map[string]string{"error_code": "1000", "error": "https://a.example/b?token=abc: no such host"}},
			"error_code=1000 https://a.example/b no such host"},
		{"basic credential removed", rowView{tags: map[string]string{"error_code": "1000", "error": "proxy said Basic cWE6c2VjcmV0 denied"}},
			"error_code=1000 proxy said Basic [REDACTED] denied"},
		{"jwt removed", rowView{tags: map[string]string{"error_code": "1000", "error": "bad token eyJhbGci.eyJzdWIi.c2ln here"}},
			"error_code=1000 bad token [REDACTED] here"},
		{"jwt with whitespace header in a URL path removed", rowView{tags: map[string]string{"error_code": "1000", "error": "Get https://a.example/cb/eyAiYWxnIjogIkhTMjU2IiB9.eyJzdWIi.c2ln: EOF"}},
			"error_code=1000 Get https://a.example/cb/[REDACTED]: EOF"},
		{"newline header jwt removed", rowView{tags: map[string]string{"error_code": "1000", "error": "tok ewogImFsZyI6ICJIUzI1NiIgfQ.eyJzdWIi.c2ln"}},
			"error_code=1000 tok [REDACTED]"},
		{"jwt after an underscore prefix in a URL path removed", rowView{tags: map[string]string{"error_code": "1000", "error": "Get https://a.example/token_eyJhbGci.eyJzdWIi.c2ln: EOF"}},
			"error_code=1000 Get https://a.example/token_[REDACTED]: EOF"},
		{"ordinary dotted text kept", rowView{tags: map[string]string{"error_code": "1000", "error": "eyes.on.it"}}, "error_code=1000 eyes.on.it"},
		{"code only", rowView{tags: map[string]string{"status": "404", "error_code": "1404"}}, "error_code=1404"},
		{"text only", rowView{tags: map[string]string{"error": "request timeout"}}, "error_code=0 request timeout"},
		{"one line", rowView{tags: map[string]string{"error_code": "1000", "error": "first\nsecond  line"}}, "error_code=1000 first second line"},
		{"capped", rowView{tags: map[string]string{"error_code": "1000", "error": long}}, "error_code=1000 " + long[:2*(maxErrorMessageRunes-16)]},
		{"no error tags", rowView{tags: map[string]string{"status": "0"}}, "Error"},
		{"success", rowView{tags: map[string]string{"status": "200", "error_code": "1000"}}, "OK"},
		{"websocket", rowView{ws: true, wsMessage: "dial: refused", tags: map[string]string{"error_code": "1212"}}, "dial: refused"},
		{"grpc", rowView{proto: protocolGRPC, grpcCode: "14", tags: map[string]string{"error_code": "1000"}}, "UNAVAILABLE"},
	}
	for _, c := range cases {
		if got := statusMessageWithError(&c.view); got != c.want {
			t.Errorf("%s: got %q, want %q", c.name, got, c.want)
		}
	}
}

// statusMessage must not change for configurations that do not ask for the error.
func TestStatusMessageColumnsFromConfig(t *testing.T) {
	cols, err := compileColumns(mustColumns(`[
		{"name":"plain","from":"computed:statusMessage"},
		{"name":"detail","from":"computed:statusMessageWithError"}
	]`), requestBuiltins, nil, "c")
	if err != nil {
		t.Fatal(err)
	}
	v := rowView{tags: map[string]string{"status": "0", "error_code": "1101", "error": "lookup: no such host"}}
	want := `{"plain":"Error","detail":"error_code=1101 lookup: no such host"}`
	if got := string(cols.appendRow(nil, &v)); got != want {
		t.Errorf("got %s, want %s", got, want)
	}
}

// The buffer drops tags no column reads, so the error tags must survive it.
func TestStatusMessageWithErrorKeepsTagsThroughBuffer(t *testing.T) {
	cfg := testSinkConfig()
	for i := range cfg.Columns {
		if cfg.Columns[i].Name == "statusMessage" {
			cfg.Columns[i].From = mustColumns(`[{"name":"statusMessage","from":"computed:statusMessageWithError"}]`)[0].From
		}
	}
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	b := newMetricBuffer(newRowEngine(cfg), 0, time.Minute)
	tags := reqTags("1")
	tags["status"], tags["error_code"], tags["error"] = "0", "1101", "lookup: no such host"
	b.add(mkSample(metrics.NewRegistry(), "http_reqs", tags, time.Unix(1700000000, 0), 1))
	rows := decodeRows(t, b.drainAll())
	if len(rows) != 1 || rows[0].StatusMessage != "error_code=1101 lookup: no such host" {
		t.Fatalf("got %+v", rows)
	}
}
