package telemetry

import (
	"runtime"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestRedactInText(t *testing.T) {
	t.Parallel()

	tests := []struct{ name, text, want string }{
		{"no URL", "connection refused", "connection refused"},
		{
			"path, query and user info go",
			`Get "https://user:pw@example.com:8443/a/b?token=abc#x": dial tcp`,
			`Get "https://example.com:8443": dial tcp`,
		},
		{"the closing dot stays", "failed https://a.example.com/x.", "failed https://a.example.com."},
		{"JSON escaped", `{"url":"https:\/\/example.com\/a?x=1"}`, `{"url":"https:\/\/example.com"}`},
		{"IPv6 with a port", "http://[::1]:8080/path", "http://[::1]:8080"},
		{"every URL of a text", "a http://one.test/x b https://two.test:81/y?z", "a http://one.test b https://two.test:81"},
		{"no host but a user name and a password", "http://user:pass", "http://" + redactedValue},
		{
			"a quoted URL with a raw space in the query",
			`Get "http://h.example.com/p?q=a b&token=secret": dial tcp`,
			`Get "http://h.example.com": dial tcp`,
		},
		{
			"a quoted URL with an escaped quote in the query",
			`Get "http://h.example.com/p?q=a\"b c&token=secret": dial tcp`,
			`Get "http://h.example.com": dial tcp`,
		},
		{
			"a quoted URL in JSON with a raw space in the query",
			`{"msg":"Get \"http://h.example.com/p?q=a b&token=secret\": dial tcp"}`,
			`{"msg":"Get \"http://h.example.com\": dial tcp"}`,
		},
		{"a quoted URL without a host", `Get "http://user:pass b": x`, `Get "http://` + redactedValue + `": x`},
		{
			"a single quoted URL with a raw space in the query",
			`Get 'http://h.example.com/p?q=a b&token=secret': dial tcp`,
			`Get 'http://h.example.com': dial tcp`,
		},
		{
			"a backtick quoted URL with a raw space in the query",
			"Get `http://h.example.com/p?q=a b&token=secret`: dial tcp",
			"Get `http://h.example.com`: dial tcp",
		},
		{"a single quoted URL without a space", "see 'http://h.example.com/p?a=1'.", "see 'http://h.example.com'."},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tt.want, redactInText(tt.text))
		})
	}
}

func TestOriginOf(t *testing.T) {
	t.Parallel()

	tests := []struct{ name, url, want string }{
		{"full URL", "https://user:pw@example.com:8443/p?q=1#f", "https://example.com:8443"},
		{"IPv6", "https://[::1]:80/x", "https://[::1]:80"},
		{"not absolute", "/relative/path?token=abc", redactedValue},
		{"empty", "", redactedValue},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tt.want, originOf(tt.url))
		})
	}
}

func TestRedactionEnabled(t *testing.T) {
	t.Parallel()

	for value, want := range map[string]bool{
		"": true, "on": true, "url": true, "ON": true, " url ": true, "sql,url": true,
		"unknown": true, "sql": true,
		"off": false, "false": false, "0": false, "no": false, " Off ": false,
	} {
		assert.Equal(t, want, redactionEnabled(value), "KBC_OTEL_REDACTION=%q", value)
	}
}

func TestRedactRequestURL(t *testing.T) {
	t.Parallel()

	tests := []struct{ name, url, want string }{
		{"user info", "https://a:SECRET@api.test/jobs/1", "https://api.test/jobs/1"},
		{
			"secret keys",
			"https://api.test/jobs?token=SECRET&limit=10&X-Amz-Signature=SECRET&sig=SECRET",
			"https://api.test/jobs?token=[redacted]&limit=10&X-Amz-Signature=[redacted]&sig=[redacted]",
		},
		{"path and query only", "/cb?code=SECRET&page=2", "/cb?code=[redacted]&page=2"},
		{"fragment", "https://api.test/cb#access_token=SECRET", "https://api.test/cb#access_token=[redacted]"},
		{"semicolon in a value", "/cb?token=a;SECRET", "/cb?token=[redacted]"},
		{
			"URL in a value",
			"/cb?next=https%3A%2F%2Fu%3ASECRET%40other.test%2FSECRET&a=1",
			"/cb?next=https://other.test&a=1",
		},
		{"no query", "/v1/items", "/v1/items"},
		{"an invalid percent sequence stays as it is", "/cb?next=%zz://x&a=1", "/cb?next=%zz://x&a=1"},
		{
			"valid and invalid sequences in one value",
			"/cb?next=a%zz%3A%2F%2Fu%3AS%40h.test%2Fx",
			"/cb?next=a%zz://h.test",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tt.want, redactRequestURL(tt.url))
		})
	}
}

func TestRedactQuery_HidesTheValueOfASecretKey(t *testing.T) {
	t.Parallel()

	for _, key := range []string{
		"token", "access_token", "refresh_token", "client_secret", "password", "passwd", "pwd", "pass",
		"X-Amz-Credential", "X-Amz-Security-Token", "X-Goog-Signature", "sig", "signature", "code",
		"code_verifier", "state", "key", "apikey", "api_key", "api-key", "x-api-key", "otp", "jwt", "auth",
		"Authorization", "userCode", "device_code", "filter%5Btoken%5D", "%74oken", "access_key", "accessKey",
		"private-key", "encryption_key", "AWSAccessKeyId", "session", "sessionid", "session_id", "sid",
		"PHPSESSID", "filter[session]",
	} {
		assert.Equal(t, key+"=[redacted]", redactQuery(key+"=SECRET"), key)
	}
}

func TestRedactQuery_KeepsOtherValues(t *testing.T) {
	t.Parallel()

	query := "page=2&limit=10&componentId=keboola.ex&keyword=x&author=y&include=state&keys=a&sides=2&sessions=3&sort[code]="

	assert.Equal(
		t,
		"page=2&limit=10&componentId=keboola.ex&keyword=x&author=y&include=state&keys=a&sides=2&sessions=3&sort[code]=[redacted]",
		redactQuery(query),
	)
}

// The check runs for every query key of every server span, so it must not build a new replacer for each key. A
// replacer costs about 6 KB per key, and the check itself about 16 bytes. The bound is loose on purpose, and it counts
// bytes: the race detector and the coverage mode change the number of allocations.
//
//nolint:paralleltest // It reads the allocation counter of the process, so no other test may run at the same time.
func TestIsSecretKey_DoesNotBuildAReplacerForEachKey(t *testing.T) {
	const runs = 1000

	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	for range runs {
		isSecretKey("include")
		isSecretKey("X-Amz-Signature")
	}
	runtime.ReadMemStats(&after)

	bytesPerRun := (after.TotalAlloc - before.TotalAlloc) / runs
	assert.Less(t, bytesPerRun, uint64(3000))
}

func BenchmarkRedactRequestURL(b *testing.B) {
	b.ReportAllocs()
	for b.Loop() {
		redactRequestURL("/v1/items?include=columns&limit=100&offset=0&token=secret")
	}
}
