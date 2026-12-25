package handlers

import "net/http"

// AboutPage says what the numbers count, how costs are estimated and what
// the words mean.
func (h *Handlers) AboutPage(w http.ResponseWriter, r *http.Request) {
	h.renderHTML(w, r, "about.html", "render about page", map[string]any{"Title": "About these numbers", "Prices": h.priceTable.Name})
}
