package telemetry

import (
	"regexp"
	"slices"
	"strings"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

var (
	userInfo  = regexp.MustCompile(`^([A-Za-z][A-Za-z0-9+.-]*://)[^/?#]*@`)
	queryPair = regexp.MustCompile(`([?&#])([^=&#]*)=([^&#]*)`)
	bracket   = regexp.MustCompile(`[\[\]]+`)
)

// ownRequestURL tells whether a span of this kind holds the URL of a request that the service received.
func ownRequestURL(kind trace.SpanKind) bool {
	return kind == trace.SpanKindServer || kind == trace.SpanKindInternal || kind == trace.SpanKindConsumer
}

// redactOwnRequestAttributes is the rule for SERVER, INTERNAL and CONSUMER spans: the path of the URL stays, and user
// info and the values of secret query keys go. A URL in any other string value is a text.
func redactOwnRequestAttributes(attributes []attribute.KeyValue) []attribute.KeyValue {
	redacted := make([]attribute.KeyValue, len(attributes))
	for i, kv := range attributes {
		switch kv.Key {
		case "url.query":
			kv.Value = attribute.StringValue(redactQuery(kv.Value.AsString()))
		case "http.target", "url.full", "http.url", "url.original":
			kv.Value = attribute.StringValue(redactRequestURL(kv.Value.AsString()))
		default:
			kv = redactTextValue(kv)
		}
		redacted[i] = kv
	}

	return redacted
}

// redactTextValue treats the string values of an attribute as texts.
func redactTextValue(kv attribute.KeyValue) attribute.KeyValue {
	switch kv.Value.Type() {
	case attribute.STRING:
		kv.Value = attribute.StringValue(redactInText(kv.Value.AsString()))
	case attribute.STRINGSLICE:
		values := kv.Value.AsStringSlice()
		for i, value := range values {
			values[i] = redactInText(value)
		}
		kv.Value = attribute.StringSliceValue(values)
	default:
	}

	return kv
}

// redactRequestURL removes the user info of a URL, and the value of every secret query key. A URL in a value stays as
// scheme, host and port.
func redactRequestURL(url string) string {
	url = userInfo.ReplaceAllString(url, "$1")

	return queryPair.ReplaceAllStringFunc(url, func(match string) string {
		groups := queryPair.FindStringSubmatch(match)
		key, value := groups[2], groups[3]
		if isSecretKey(key) {
			value = redactedValue
		} else if decoded := rawURLDecode(value); strings.Contains(decoded, "://") {
			value = redactInText(decoded)
		}

		return groups[1] + key + "=" + value
	})
}

func redactQuery(query string) string {
	return strings.TrimPrefix(redactRequestURL("?"+query), "?")
}

// isSecretKey tells whether the value of a query key is secret. The key is compared in lower case, without `-` and `_`,
// and a key such as filter[code] counts when one of its segments does.
func isSecretKey(key string) bool {
	key = strings.ReplaceAll(strings.ReplaceAll(strings.ToLower(rawURLDecode(key)), "-", ""), "_", "")
	segments := []string{key}
	if strings.ContainsAny(key, "[]") {
		segments = bracket.Split(key, -1)
	}
	if slices.ContainsFunc(segments, isSecretSegment) {
		return true
	}

	for _, fragment := range []string{
		"passw", "secret", "token", "authorization", "signature", "verifier", "credential", "apikey",
	} {
		if strings.Contains(key, fragment) {
			return true
		}
	}

	return false
}

func isSecretSegment(segment string) bool {
	switch segment {
	case "":
		return false
	case "auth", "code", "devicecode", "jwt", "otp", "pass", "pwd", "sig", "state", "usercode", "sid":
		return true
	}

	// The names of keys and sessions, such as api_key, AWSAccessKeyId and PHPSESSID.
	for _, suffix := range []string{"key", "keyid", "sessid", "session", "sessionid"} {
		if strings.HasSuffix(segment, suffix) {
			return true
		}
	}

	return false
}

// rawURLDecode decodes the valid %XX sequences and keeps an invalid one as it is, as PHP rawurldecode does. It does
// not turn `+` into a space.
func rawURLDecode(value string) string {
	if !strings.Contains(value, "%") {
		return value
	}

	var decoded strings.Builder
	for i := 0; i < len(value); i++ {
		if value[i] == '%' && i+2 < len(value) && isHex(value[i+1]) && isHex(value[i+2]) {
			decoded.WriteByte(unhex(value[i+1])<<4 | unhex(value[i+2]))
			i += 2
			continue
		}
		decoded.WriteByte(value[i])
	}

	return decoded.String()
}

func isHex(c byte) bool {
	return c >= '0' && c <= '9' || c >= 'a' && c <= 'f' || c >= 'A' && c <= 'F'
}

func unhex(c byte) byte {
	switch {
	case c >= '0' && c <= '9':
		return c - '0'
	case c >= 'a' && c <= 'f':
		return c - 'a' + 10
	default:
		return c - 'A' + 10
	}
}
