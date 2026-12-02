package whatsmiau

import (
	"errors"
	"net/url"
)

const (
	redactedWebhookQuery  = "REDACTED"
	unparseableWebhookURL = "[unparseable webhook url]"
)

// redactWebhookURLForLog removes the parts of a webhook URL that commonly carry
// credentials (query string, userinfo and fragment) so it can be logged safely.
func redactWebhookURLForLog(rawURL string) string {
	u, err := url.Parse(rawURL)
	if err != nil {
		return unparseableWebhookURL
	}
	if u.User != nil {
		u.User = url.User(redactedWebhookQuery)
	}
	if u.RawQuery != "" || u.ForceQuery {
		u.RawQuery = redactedWebhookQuery
		u.ForceQuery = false
	}
	u.Fragment = ""
	u.RawFragment = ""
	return u.String()
}

func redactWebhookErrorForLog(err error) error {
	var urlErr *url.Error
	if err == nil || !errors.As(err, &urlErr) {
		return err
	}
	return &url.Error{Op: urlErr.Op, URL: redactWebhookURLForLog(urlErr.URL), Err: urlErr.Err}
}
