// Browse and Compare levels. htmx swaps a level (level_nav.html) into
// #browse-target or #compare-target; this keeps the rest of the page in
// step with it, and Compare's two pickers in step with each other.
(function () {
    'use strict';

    function isTarget(el) {
        return !!el && (el.id === 'browse-target' || el.id === 'compare-target');
    }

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
