package templates

import (
	"net/url"
)

// BrowseLink returns the URL of a drill-down link to prefix in
// inventory inventoryID at page size pageSize: what url.Values of the
// three encodes, empty values left out. Handlers set it per row as the
// link's href and hx-get, so a table row costs no template func calls
// for its link.
func (b BasePath) BrowseLink(inventoryID, prefix, pageSize string) string {
	return linkURL(b, "/browse", [][2]string{{"inventory_id", inventoryID}, {"page_size", pageSize}, {"prefix", prefix}})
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
