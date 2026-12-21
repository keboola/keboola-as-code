package telemetry

import (
	"runtime"
	"strings"
	"testing"
	"time"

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
		{
			"a relative URL in a value, encoded",
			"/sign_in?rd=%2Fapp%3Ftoken%3DSECRET&a=1",
			"/sign_in?rd=/app?token=[redacted]&a=1",
		},
		{"a relative URL in a value, raw question mark", "/cb?next=/x?token=SECRET", "/cb?next=/x?token=[redacted]"},
		{
			"a relative URL in a value, encoded fragment",
			"/cb?rd=%2Fapp%23access_token%3DSECRET",
			"/cb?rd=/app#access_token=[redacted]",
		},
		{"a relative URL in a value, key of the list", "/cb?rd=%2Fapp%3Fcode%3DSECRET", "/cb?rd=/app?code=[redacted]"},
		{
			"a relative URL in a value, only the secret pair changes",
			"/cb?rd=%2Fapp%3Fpage%3D2%26token%3DSECRET&a=1",
			"/cb?rd=/app?page=2&token=[redacted]&a=1",
		},
		{
			"a relative URL in a value without a secret stays as it is",
			"/cb?rd=%2Fapp%3Fpage%3D2&a=1",
			"/cb?rd=%2Fapp%3Fpage%3D2&a=1",
		},
		{"a question mark in a value stays as it is", "/cb?q=what%3F&a=1", "/cb?q=what%3F&a=1"},
		{"an ampersand in the path, secret first value", "/a&b?code=SECRET", "/a&b?code=[redacted]"},
		{"an ampersand in the path, more pairs", "/a&b=1?code=SECRET&page=2", "/a&b=1?code=[redacted]&page=2"},
		{"an ampersand in the path, fragment", "/a&b#access_token=SECRET", "/a&b#access_token=[redacted]"},
		{
			"an ampersand in the path of an absolute URL",
			"https://u:pw@h.test/a&b?code=SECRET",
			"https://h.test/a&b?code=[redacted]",
		},
		{"the path is not a query", "/a&token=SECRET/x", "/a&token=SECRET/x"},
		{
			"a query string without a question mark in a value, encoded",
			"/cb?next=a%26token%3DSECRET&page=2",
			"/cb?next=a&token=[redacted]&page=2",
		},
		{
			"a query string in a value, with a later question mark",
			"/cb?filter=a%26token%3DSECRET%26next%3D%2Fx%3Fy%3D1",
			"/cb?filter=a&token=[redacted]&next=/x?y=1",
		},
		{
			"a query string in a value, with a later fragment",
			"/cb?f=x%26token%3DSECRET%23frag",
			"/cb?f=x&token=[redacted]#frag",
		},
		{
			"a query string in a value, ending with a question mark",
			"https://h.test/a?b=c%26token%3DSECRET%3Fz",
			"https://h.test/a?b=c&token=[redacted]",
		},
		{
			"a relative URL with a query string in its path, in a value",
			"/cb?state=ok&rd=%2Fapp%26token%3DSECRET%3Fpage%3D2",
			"/cb?state=[redacted]&rd=/app&token=[redacted]",
		},
		{
			"the first pair of a query string in a value",
			"/cb?q=state%3Dopen%26page%3D2",
			"/cb?q=state=[redacted]&page=2",
		},
		{
			"the first pair of a query string in a value, with a later question mark",
			"/cb?q=token%3DSECRET%3Fx%3D1",
			"/cb?q=token=[redacted]",
		},
		{
			"a query string without a question mark in a value, a harmless pair stays",
			"/cb?next=a%26page%3D2",
			"/cb?next=a%26page%3D2",
		},
		{
			"a relative URL with a scheme in a later pair, encoded",
			"/cb?rd=%2Fapp%3Ftoken%3DSECRET%26next%3Dhttps%3A%2F%2Fa.test",
			"/cb?rd=/app?token=[redacted]&next=https://a.test",
		},
		{
			"a relative URL with a scheme in a later pair, raw",
			"/cb?rd=/app?token=SECRET;next=https://a.test",
			"/cb?rd=/app?token=[redacted]",
		},
		{
			"a URL with a query in a text value is cut to the host",
			"/cb?msg=see%20https%3A%2F%2Fh.test%2Fdoc%3Fpage%3D2%20please",
			"/cb?msg=see https://h.test please",
		},
		{
			"a URL of a relative URL with a %20 in its path is cut to the host",
			"/cb?rd=%2Fapp%3Fnext%3Dhttps%3A%2F%2Fa.test%2Fteam%2520folder%3Ftoken%3DSECRET-CANARY",
			"/cb?rd=/app?next=https://a.test",
		},
		{
			"a URL of a relative URL with a JSON state is cut to the host",
			"/cb?rd=%2Fapp%3Fnext%3Dhttps%3A%2F%2Fidp.test%2Fauth%3Fstate%3D%257B%2522csrf%2522%253A%2522TAIL%2522%257D",
			"/cb?rd=/app?next=https://idp.test",
		},
		{
			"a URL of a relative URL with a space in a password is cut to the host",
			"/cb?rd=%2Fapp%3Fnext%3Dhttps%3A%2F%2Fa.test%2Fcb%3Fpassword%3Dmy%2520TAIL",
			"/cb?rd=/app?next=https://a.test",
		},
		{
			"a URL of a relative URL with a space in its user info is cut to the host",
			"/cb?rd=%2Fapp%3Fnext%3Dhttps%3A%2F%2Fu%3Amy%2520TAIL%40a.test%2Fcb",
			"/cb?rd=/app?next=https://a.test",
		},
		{
			"a secret query after a space in a URL of a relative URL",
			"/cb?rd=%2Fapp%3Fnext%3Dhttps%3A%2F%2Fa.test%2Fteam%20folder%3Ftoken%3DSECRET-CANARY",
			"/cb?rd=/app?next=https://a.test folder?token=[redacted]",
		},
		{"a question mark in a secret key, at the top level", "/cb?access_token?type=SECRET-CANARY", "/cb?access_token?type=[redacted]"},
		{
			"a question mark in a secret key, after another pair",
			"/cb?a=1&access_token?type=SECRET-CANARY",
			"/cb?a=1&access_token?type=[redacted]",
		},
		{
			"a question mark in a secret key, in a value",
			"/cb?x=/y?access_token?type=SECRET-CANARY",
			"/cb?x=/y?access_token?type=[redacted]",
		},
		{"a secret name before a question mark in a key", "/cb?/app?code=SECRET&page=2", "/cb?/app?code=[redacted]&page=2"},
		{"a secret name after a question mark in a key", "/cb?next?code=SECRET", "/cb?next?code=[redacted]"},
		{"a question mark at the end of a secret key", "/cb?password?=SECRET-CANARY", "/cb?password?=[redacted]"},
		{"a secret word in the path of a relative URL, encoded", "/cb?rd=%2Foauth%2Ftoken%3Fpage%3D2", "/cb?rd=%2Foauth%2Ftoken%3Fpage%3D2"},
		{"a secret word in the path of a relative URL", "/cb?rd=/token?page=2", "/cb?rd=/token?page=2"},
		{
			"a value that starts with a scheme is cut to the host",
			"/cb?rd=https%3A%2F%2Fa.test%2Fapp%3Ftoken%3DSECRET",
			"/cb?rd=https://a.test",
		},
		// A value is decoded once, so a double encoded relative URL is not looked into.
		{
			"a double encoded relative URL in a value stays as it is",
			"/cb?rd=%252Fapp%253Ftoken%253DSECRET",
			"/cb?rd=%252Fapp%253Ftoken%253DSECRET",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tt.want, redactRequestURL(tt.url))
		})
	}
}

// A relative URL in a value is looked into three levels deep, so the cost of a URL grows with its length, not with the
// square or the cube of it.
func TestRedactRequestURL_LooksIntoANestedValueThreeLevelsDeep(t *testing.T) {
	t.Parallel()

	tests := []struct{ name, url, want string }{
		{
			"three levels of keys before the secret key",
			"/cb?a=/x?b=/y?c=/z?token=SECRET",
			"/cb?a=/x?b=/y?c=/z?token=[redacted]",
		},
		{
			"four levels of keys before the secret key stay as they are",
			"/cb?a=/w?b=/x?c=/y?d=/z?token=SECRET",
			"/cb?a=/w?b=/x?c=/y?d=/z?token=SECRET",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tt.want, redactRequestURL(tt.url))
		})
	}
}

// The depth limit is part of the rule: a value is followed down three steps. Each nested query and each extra `=` in a
// chain is one step, and the parts below the third step stay as they are.
func TestRedactRequestURL_DepthLimitCountsEachEqualsSignOfAChain(t *testing.T) {
	t.Parallel()

	tests := []struct{ name, url, want string }{
		{
			"a chain of three steps is followed",
			"/cb?a=b=c=d?token=SECRET",
			"/cb?a=b=c=d?token=[redacted]",
		},
		{
			"the part below the third step of a chain stays as it is",
			"/cb?a=b=c=d=e?token=SECRET",
			"/cb?a=b=c=d=e?token=SECRET",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tt.want, redactRequestURL(tt.url))
		})
	}
}

// The bound is loose on purpose: a URL of 32 KB with a nested pair in every value took from two to thirty seconds when
// the nesting had no limit, and it takes a few milliseconds with the limit.
func TestRedactRequestURL_DeepNestingIsCheap(t *testing.T) {
	t.Parallel()

	for name, url := range map[string]string{
		"raw":     "/cb" + strings.Repeat("?a=", 32<<10/len("?a=")),
		"encoded": "/cb?r=" + strings.Repeat("%3Fa%3D", 32<<10/len("%3Fa%3D")),
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			start := time.Now()
			redactRequestURL(url)

			assert.Less(t, time.Since(start), time.Second)
		})
	}
}

func TestRedactQuery_LooksIntoAQueryStringInAValueWithALaterQuestionMark(t *testing.T) {
	t.Parallel()

	assert.Equal(
		t,
		"filter=a&token=[redacted]&next=/x?y=1",
		redactQuery("filter=a%26token%3DSECRET%26next%3D%2Fx%3Fy%3D1"),
	)
}

func TestRedactQuery_HidesTheValueOfASecretKey(t *testing.T) {
	t.Parallel()

	for _, key := range []string{
		"token", "access_token", "refresh_token", "client_secret", "password", "passwd", "pwd", "pass",
		"X-Amz-Credential", "X-Amz-Security-Token", "X-Goog-Signature", "sig", "signature", "code",
		"code_verifier", "state", "key", "apikey", "api_key", "api-key", "x-api-key", "otp", "jwt", "auth",
		"Authorization", "userCode", "device_code", "filter%5Btoken%5D", "%74oken", "access_key", "accessKey",
		"private-key", "encryption_key", "AWSAccessKeyId", "session", "sessionid", "session_id", "sid",
		"PHPSESSID", "filter[session]", "authcode", "auth_code", "assertion", "client_assertion", "samlresponse",
		"SAMLResponse", "ticket",
	} {
		assert.Equal(t, key+"=[redacted]", redactQuery(key+"=SECRET"), key)
	}
}

func TestRedactQuery_KeepsOtherValues(t *testing.T) {
	t.Parallel()

	query := "page=2&limit=10&componentId=keboola.ex&keyword=x&author=y&include=state&keys=a&sides=2&sessions=3&ticketid=5&sort[code]="

	assert.Equal(
		t,
		"page=2&limit=10&componentId=keboola.ex&keyword=x&author=y&include=state&keys=a&sides=2&sessions=3&ticketid=5&sort[code]=[redacted]",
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
