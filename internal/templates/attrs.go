package templates

import (
	"net/url"
)

// BrowseView is what every link of a Browse page keeps: the inventory and,
// unless they are the default ones, its run, the run it is compared with
// and the page size.
type BrowseView struct {
	Inventory, Run, Since, PageSize string
}

// BrowseLink returns the URL of prefix in v: what url.Values of its
// parameters encodes, empty values left out. Handlers set it per row as
// the link's href and hx-get, so a table row costs no template func calls
// for its link.
func (b BasePath) BrowseLink(v BrowseView, prefix string) string {
	return linkURL(b, "/browse", [][2]string{{"inventory", v.Inventory}, {"page_size", v.PageSize}, {"prefix", prefix}, {"run", v.Run}, {"since", v.Since}})
}

// CompareLink returns the URL of a compare drill-down link: what a
// url.Values of from, to, prefix, pageSize and, when set,
// show_unchanged=true encodes, empty values left out.
func (b BasePath) CompareLink(from, to, prefix, pageSize string, showUnchanged bool) string {
	show := ""
	if showUnchanged {
		show = "true"
	}

	return linkURL(b, "/compare", [][2]string{{"from", from}, {"page_size", pageSize}, {"prefix", prefix}, {"show_unchanged", show}, {"to", to}})
}

// linkURL builds path under base plus the query of kvs, which are in key
// order and whose keys need no escaping; empty values are left out.
func linkURL(base BasePath, path string, kvs [][2]string) string {
	var buf [256]byte
	dst := append(buf[:0], base...)
	dst = append(dst, path...)
	sep := byte('?')
	for _, kv := range kvs {
		if kv[1] == "" {
			continue
		}
		dst = append(dst, sep)
		sep = '&'
		dst = append(dst, kv[0]...)
		dst = append(dst, '=')
		dst = append(dst, url.QueryEscape(kv[1])...)
	}

	return string(dst)
}
