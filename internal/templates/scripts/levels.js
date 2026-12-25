// Browse and Compare levels. htmx swaps a level into #browse-target or
// #compare-target, or one page of a level's children into #children; this
// keeps the rest of the page in step with it, submits Browse's form when a
// choice changes, and keeps Compare's two pickers in step with each other.
(function () {
    'use strict';

    var TARGETS = ['browse-target', 'compare-target', 'children'];
    function isTarget(el) { return !!el && TARGETS.indexOf(el.id) >= 0; }

    // Loading: marked on the container, which outlives the link that
    // started the request.
    document.addEventListener('htmx:beforeRequest', function (e) {
        if (isTarget(e.detail.target)) e.detail.target.setAttribute('aria-busy', 'true');
    });
    document.addEventListener('htmx:afterRequest', function (e) {
        if (isTarget(e.detail.target)) e.detail.target.removeAttribute('aria-busy');
    });

    document.addEventListener('htmx:afterSwap', function (e) {
        var target = e.detail.target;
        if (!isTarget(target)) return;
        // Before the browser paints, so the page never flashes elsewhere.
        if (target.getBoundingClientRect().top < 0) target.scrollIntoView({ block: 'start' });

        var form = target.querySelector('[data-level-form]');
        var box = document.getElementById('prefix');
        if (form && box) box.value = form.getAttribute('data-prefix');

        // htmx moves focus to the element with the id of the one that had
        // it; a link that is gone leaves it nowhere.
        if (!document.activeElement || document.activeElement === document.body) {
            var title = target.querySelector('#level-title');
            if (title) title.focus({ preventScroll: true });
        }
        var region = document.querySelector('[data-live-announce]');
        if (form && region) region.textContent = form.getAttribute('data-announce');
    });

    // Browse: another inventory starts at its newest run and root, another
    // run at the one before it. Empty fields stay out of the URL.
    var browse = document.getElementById('browse-form');
    if (browse) {
        var fields = function () { return Array.prototype.slice.call(browse.elements); };
        browse.addEventListener('change', function (e) {
            if (e.target.tagName !== 'SELECT') return;
            var drop = { inventory: ['run', 'since', 'prefix', 'escaped'], run: ['since'] }[e.target.name] || [];
            fields().forEach(function (f) { if (drop.indexOf(f.name) >= 0) f.disabled = true; });
            browse.requestSubmit();
        });
        browse.addEventListener('submit', function () {
            fields().forEach(function (f) { if (f.name && !f.value) f.disabled = true; });
        });
        // Back to this page as it was left: usable, and showing its own level.
        window.addEventListener('pageshow', function (e) {
            if (!e.persisted) return;
            fields().forEach(function (f) { f.disabled = false; });
            browse.reset();
        });
    }

    // Compare: only another run of From's configuration can be To.
    var from = document.getElementById('from');
    var to = document.getElementById('to');
    if (!from || !to) return;
    function pairPickers() {
        var chosen = from.selectedOptions[0];
        var group = chosen && chosen.value ? chosen.parentNode.label : null;
        Array.prototype.forEach.call(to.options, function (o) {
            if (!o.value) return;
            o.parentNode.disabled = group !== null && o.parentNode.label !== group;
            o.disabled = o.value === from.value;
        });
        var picked = to.selectedOptions[0];
        if (picked && (picked.disabled || picked.parentNode.disabled)) to.value = '';
    }
    from.addEventListener('change', pairPickers);
    pairPickers();
})();
