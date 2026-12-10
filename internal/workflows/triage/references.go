package triage

import (
	"context"
	"encoding/base64"
	"fmt"
	"regexp"
	"sort"
	"strconv"
	"strings"

	"pi-workflow-controller/internal/contract"
)

const (
	referenceConfluence = "confluence-page"
	referencePR         = "pull-request"
)

// Reference is one document the ticket text links to: a Confluence page on
// the ticket's own host or a GitHub pull request.
type Reference struct {
	URL    string `json:"url"`
	Kind   string `json:"kind"`
	Source Source `json:"source"`
}

var pullRequestLink = regexp.MustCompile(`https://github\.com/([A-Za-z0-9_.-]+)/([A-Za-z0-9_.-]+)/pull/([0-9]+)`)

// confluenceLinks returns the page-link patterns of one host: the page id
// (or, for the last, the short-link code) is submatch 1.
func confluenceLinks(host string) []*regexp.Regexp {
	host = strings.ToLower(host)
	base := `(?i:https://` + regexp.QuoteMeta(host) + `)`
	return []*regexp.Regexp{
		regexp.MustCompile(base + `/wiki/spaces/[^/"\s\\]+/pages/([0-9]+)`),
		regexp.MustCompile(base + `/wiki/pages/viewpage\.action\?pageId=([0-9]+)`),
		regexp.MustCompile(base + `/wiki/x/([A-Za-z0-9_-]+)`),
	}
}

// tinyPageID decodes a Confluence short-link code: the page id as a
// little-endian integer in base64 with / and + written as - and _, the
// padding and trailing zero sextets dropped.
func tinyPageID(code string) (string, bool) {
	// Trailing zero sextets ("A") are dropped, so pad back to the 8-byte
	// form (11 sextets and one "=") rather than only to a multiple of four.
	s := strings.NewReplacer("-", "/", "_", "+").Replace(code)
	if len(s) > 11 {
		return "", false
	}
	raw, err := base64.StdEncoding.DecodeString(s + strings.Repeat("A", 11-len(s)) + "=")
	if err != nil {
		return "", false
	}
	var id uint64
	for i, b := range raw {
		id |= uint64(b) << (8 * i)
	}
	return strconv.FormatUint(id, 10), true
}

// referenceKey names the document a URL points at, so one page or pull
// request linked in different forms counts once; ok is false for any other
// URL. The URL must start with the link, query and fragment may follow.
func referenceKey(links []*regexp.Regexp, url string) (key, kind string, ok bool) {
	if m := pullRequestLink.FindStringSubmatch(url); m != nil && strings.HasPrefix(url, m[0]) {
		return "pull-request:" + strings.ToLower(m[1]+"/"+m[2]) + "#" + m[3], referencePR, true
	}
	for n, re := range links {
		m := re.FindStringSubmatch(url)
		if m == nil || !strings.HasPrefix(url, m[0]) {
			continue
		}
		id := m[1]
		if n == 2 {
			var decoded bool
			if id, decoded = tinyPageID(id); !decoded {
				return "", "", false
			}
		}
		return "confluence-page:" + id, referenceConfluence, true
	}
	return "", "", false
}

// referencedDocuments lists every Confluence page and pull request the raw
// ticket text links to, by referenceKey, with the URL as first seen.
func referencedDocuments(links []*regexp.Regexp, raw ...[]byte) map[string]Reference {
	found := map[string]Reference{}
	add := func(url string) {
		if key, kind, ok := referenceKey(links, url); ok {
			if _, dup := found[key]; !dup {
				found[key] = Reference{URL: url, Kind: kind}
			}
		}
	}
	for _, b := range raw {
		text := string(b)
		for _, m := range pullRequestLink.FindAllString(text, -1) {
			add(m)
		}
		for _, re := range links {
			for _, m := range re.FindAllString(text, -1) {
				add(m)
			}
		}
	}
	return found
}

// checkReferences requires an entry for every Confluence page and pull
// request that the raw issue, its comment pages or its linked issue
// snapshots link to, once each. Further documents may be listed. Whether a
// listed document is available follows the common source rules.
func checkReferences(ctx context.Context, ref contract.Ref, p contract.Publication[Intake], host string, check func(field string, s Source) error) error {
	v := p.Data
	links := confluenceLinks(host)
	var raw [][]byte
	for _, s := range append(append([]Source{v.Issue}, commentSources(v)...), linkedSources(v)...) {
		if s.Status != "available" {
			continue
		}
		b, err := rawFile(ctx, ref, p.Files, s.FileID)
		if err != nil {
			return err
		}
		raw = append(raw, b)
	}
	listed := map[string]bool{}
	for i, r := range v.References {
		field := fmt.Sprintf("references[%d]", i)
		key, kind, ok := referenceKey(links, r.URL)
		if !ok {
			return fmt.Errorf("%s.url: got %q; want a Confluence page URL on the ticket's host (/wiki/spaces/<space>/pages/<id>, /wiki/x/<code> or /wiki/pages/viewpage.action?pageId=<id>) or a GitHub pull request URL", field, r.URL)
		}
		if r.Kind != kind {
			return fmt.Errorf("%s.kind: got %q; want %q for %s", field, r.Kind, kind, r.URL)
		}
		if listed[key] {
			return fmt.Errorf("%s.url: got %s, which names the same document as an earlier entry; want each document once", field, r.URL)
		}
		listed[key] = true
		if err := check(field+".source", r.Source); err != nil {
			return err
		}
	}
	var missing []string
	for key, r := range referencedDocuments(links, raw...) {
		if !listed[key] {
			missing = append(missing, r.Kind+" "+r.URL)
		}
	}
	if len(missing) > 0 {
		sort.Strings(missing)
		return fmt.Errorf("references: got %d entries; the issue, its comments or its linked issues also link %s; want one entry for every linked Confluence page and pull request", len(v.References), strings.Join(missing, ", "))
	}
	return nil
}

func commentSources(v Intake) []Source {
	var out []Source
	for _, c := range v.Comments {
		out = append(out, c.Source)
	}
	return out
}

func linkedSources(v Intake) []Source {
	var out []Source
	for _, l := range v.Linked {
		out = append(out, l.Source)
	}
	return out
}
