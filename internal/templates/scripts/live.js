// Live job updates. One EventSource per page (on pages that carry
// [data-live-jobs]) receives job snapshots from /api/jobs/stream and:
//
//   - updates progress bars and progress text in place, so a running
//     build costs no HTML requests and its bar animates instead of
//     being replaced;
//   - refreshes a block (htmx event "live-refresh") only when what it
//     shows changed shape: a job started, changed state, or (for elements
//     with data-live-stage) changed stage; the catalog changed a run
//     outside a job; S3 listed other runs; or a run's button did
//     something;
//   - refreshes every block after a break in the stream, since events
//     are not replayed;
//   - polls live elements while the stream is down, and after a few
//     seconds down shows [data-live-status] (layout.html);
//   - puts focus back when a refresh removed the focused control;
//   - tells screen readers, through [data-live-announce] (layout.html),
//     when a build it watched ends.
//
// A hidden tab closes its stream, one of the browser's few connections
// to the origin.
//
// [data-live-inv="<run id>"] shows a run's job; template "job_attrs"
// records the state it was rendered with. Inside it, [data-live-bar] and
// [data-live-text] are kept current. The nearest [data-background-refresh]
// around it is what refreshes. [data-run-group="<source>/<name>"] shows a
// configuration's runs, [data-live-list] all configurations, and
// [data-live-any] depends on every run. [data-elapsed-since] (RFC 3339)
// renders a ticking "elapsed" clock and [data-deadline] a "~T left"
// countdown.
(function () {
    'use strict';
    if (!document.querySelector('[data-live-jobs]') || !window.EventSource || !window.htmx) return;

    var BUILD_STAGES = ['downloading', 'building', 'finalizing'];
    var FETCH_STAGES = ['fetching'];
    var LIVE = { queued: true, running: true };
    var base = document.querySelector('meta[name="base-path"]').content;

    var latest = {};     // inventory id -> newest job snapshot
    var receivedAt = {}; // inventory id -> when it arrived
    var wantedAt = {};   // refreshed block's id -> when a change last asked for it
    var eta = {};        // job id + counter -> smoothed ETA state
    var snapshotIDs = null;
    var connected = false;
    var source = null;
    var retryMs = 2000;
    var retryTimer = null;
    var statusTimer = null;
    var paused = false;  // closed while the tab is hidden
    var missed = false;  // the stream broke; the next sync refreshes everything
    var skew = null;     // server clock minus ours, once the server told it

    function liveElements(inv) {
        var out = [];
        document.querySelectorAll('[data-live-inv]').forEach(function (el) {
            if (el.getAttribute('data-live-inv') === inv) out.push(el);
        });
        return out;
    }

    // block is the element that refreshes el.
    function block(el) { return el.closest('[data-background-refresh]'); }

    // groups returns the blocks of configuration cfg.
    function groups(cfg) {
        return Array.prototype.filter.call(document.querySelectorAll('[data-run-group]'), function (g) {
            return g.getAttribute('data-run-group') === cfg;
        });
    }

    function configOf(inv) { return String(inv).split('/').slice(0, 2).join('/'); }

    // refresh asks for el's block again after a change.
    function refresh(el, delay) {
        var b = block(el);
        if (!b) return;
        wantedAt[b.id] = Date.now();
        ask(b, delay);
    }

    // ask requests block b, coalescing bursts into one request.
    function ask(b, delay) {
        if (b._liveTimer) return;
        b._liveTimer = setTimeout(function send() {
            b._liveTimer = null;
            if (!document.body.contains(b)) return;
            if (!b.hasAttribute('data-live-list')) {
                window.htmx.trigger(b, 'live-refresh');
            } else if (editing(b)) {
                b._liveTimer = setTimeout(send, 1000);
            } else {
                window.htmx.trigger(b, 'list-refresh');
            }
        }, delay || 80);
    }

    // editing: replacing the list would lose an auto-load setting that is
    // being changed or saved.
    function editing(list) {
        return Array.prototype.some.call(list.querySelectorAll('[data-autoload-form]'), function (form) {
            return form.classList.contains('htmx-request') || Array.prototype.some.call(form.elements, function (i) {
                return i.type === 'number' && (i === document.activeElement || i.value !== i.defaultValue);
            });
        });
    }

    function refreshRun(inv) {
        liveElements(inv).concat(groups(configOf(inv))).forEach(function (el) { refresh(el); });
        refreshAny();
    }

    function refreshAll() {
        document.querySelectorAll('[data-live-list], #run-drawer-body').forEach(function (el) { refresh(el); });
        refreshAny();
    }

    // askedAt is when the HTML around el was requested: a change that
    // arrived before then is already in it.
    function askedAt(el) {
        for (; el; el = el.parentElement) {
            if (el._asked) return el._asked;
        }
        return performance.timeOrigin;
    }

    function newer(el, inv) { return (receivedAt[inv] || 0) >= askedAt(el); }

    // serverNow is the time on the server's clock, which every time it
    // sends is on.
    function serverNow() { return Date.now() + (skew || 0); }

    // stale reports whether el's rendered state no longer matches job.
    function stale(el, job) {
        if (!job) return false;
        var id = el.getAttribute('data-job-id') || '';
        var state = el.getAttribute('data-job-state') || '';
        if (id !== job.ID) return true;
        if (state !== job.State) return true;
        if (el.hasAttribute('data-live-stage') && el.getAttribute('data-live-stage') !== (job.Stage || '')) return true;
        return false;
    }

    function pct(job) {
        if (!job.StageTotal || job.StageTotal <= 0 || !job.StageDone || job.StageDone <= 0) return 0;
        if (job.StageDone >= job.StageTotal) return 100;
        return Math.floor(job.StageDone * 100 / job.StageTotal);
    }

    // counterStart is when the current progress counter started: the
    // in-progress stage's start time.
    function counterStart(job) {
        if (job.StepStartedAt) return Date.parse(job.StepStartedAt);
        var stages = job.Stages || [];
        for (var i = stages.length - 1; i >= 0; i--) {
            if (stages[i].n === job.Stage && stages[i].s) return Date.parse(stages[i].s);
        }
        return NaN;
    }

    // remaining estimates the current counter's time left in ms, smoothed
    // so it counts down between updates instead of jumping with each.
    function remaining(job, now) {
        var key = job.ID + '|' + job.Stage + '|' + (job.Step || '');
        var done = job.StageDone, total = job.StageTotal;
        var start = counterStart(job);
        var elapsed = now - start;
        if (skew === null || !(done > 0) || !(total > done) || isNaN(start) || elapsed < 2000 || done / total < 0.02) {
            delete eta[key];
            return NaN;
        }
        var fresh = elapsed * (total - done) / done;
        var st = eta[key];
        if (!st) {
            st = eta[key] = { deadline: now + fresh, done: done };
        } else if (st.done !== done) {
            // New progress: move the deadline part of the way toward the
            // new estimate, so one fast or slow tick doesn't swing it.
            st.deadline = 0.6 * st.deadline + 0.4 * (now + fresh);
            st.done = done;
        }
        // Slower than estimated: estimate again.
        if (st.deadline <= now) st.deadline = now + fresh;
        return st.deadline - now;
    }

    // formatDuration matches the server's clock helper (templates
    // clock): whole seconds, "1m5s", "2h3m".
    function formatDuration(ms) {
        var s = Math.floor(ms / 1000);
        if (s < 60) return s + 's';
        var m = Math.floor(s / 60);
        if (m < 60) return m + 'm' + (s % 60 ? (s % 60) + 's' : '');
        var h = Math.floor(m / 60);
        return h + 'h' + (m % 60 ? (m % 60) + 'm' : '');
    }

    function formatETA(ms) {
        if (isNaN(ms)) return '';
        // Coarser steps the further out it is: a long estimate is rough.
        var s = ms / 1000;
        if (s < 60) return '~' + Math.ceil(s / 5) * 5 + 's left';
        if (s < 600) return '~' + formatDuration(Math.ceil(s / 10) * 10000) + ' left';
        return '~' + formatDuration(Math.ceil(s / 60) * 60000) + ' left';
    }

    function progressText(job, now) {
        if (job.State === 'queued') return 'Queued — waiting for a free build slot';
        var parts = [job.StageLabel || job.Stage || 'Starting…'];
        if (job.Step) parts[0] += ' · ' + job.Step;
        var p = pct(job);
        if (p > 0) parts.push(p + '%');
        var e = formatETA(remaining(job, now));
        if (e) parts.push(e);
        return parts.join(' · ');
    }

    // segments returns one {fill, active} per pipeline stage: stages
    // before the current one full, the current one at its counter (or
    // active with no fill while it has no total), later ones empty. The
    // bar as a whole never moves backwards when a stage starts.
    // Mirrors liveSegments in internal/templates/live.go. Merging spilled
    // runs happens inside the build segment, before the index build's
    // own counter starts, so it shows there as indeterminate.
    function segments(job) {
        var order = job.Stage === 'fetching' ? FETCH_STAGES : BUILD_STAGES;
        var idx = order.indexOf(job.Stage);
        var counted = true;
        if (job.Stage === 'merging') { idx = 1; counted = false; }
        var fill = counted ? stageFill(job) : 0;
        return order.map(function (name, i) {
            if (job.State === 'succeeded') return { fill: 100, active: false };
            if (idx < 0) return { fill: 0, active: i === 0 && job.State === 'running' };
            if (i < idx) return { fill: 100, active: false };
            if (i > idx) return { fill: 0, active: false };
            return { fill: fill, active: LIVE[job.State] === true };
        });
    }

    // stageFill is how full the current stage's segment is. A stage with
    // steps (finalizing) restarts its counter at every step, and how
    // many steps are left is unknown, so each step fills half of what
    // the stage has left: the segment only ever grows, reaches the end
    // only when the stage does, and a new step never empties it.
    var stepFill = {}; // job id -> {stage, step, base}
    function stageFill(job) {
        if (!job.Step) return pct(job);
        var st = stepFill[job.ID];
        if (!st || st.stage !== job.Stage) {
            st = stepFill[job.ID] = { stage: job.Stage, step: job.Step, base: 0 };
        } else if (st.step !== job.Step) {
            st.base += (1 - st.base) / 2;
            st.step = job.Step;
        }
        return Math.floor(100 * (st.base + (1 - st.base) / 2 * pct(job) / 100));
    }

    function renderBar(bar, job) {
        var segs = segments(job);
        var cells = bar.querySelectorAll('[data-seg]');
        if (cells.length !== segs.length) {
            bar.innerHTML = '';
            segs.forEach(function () {
                var seg = document.createElement('div');
                seg.setAttribute('data-seg', '');
                seg.className = 'live-seg';
                seg.appendChild(document.createElement('div'));
                bar.appendChild(seg);
            });
            cells = bar.querySelectorAll('[data-seg]');
        }
        var total = 0;
        segs.forEach(function (s, i) {
            var cell = cells[i];
            cell.classList.toggle('is-indeterminate', s.active && s.fill === 0);
            cell.firstChild.style.width = s.fill + '%';
            total += s.fill;
        });
        bar.setAttribute('aria-valuenow', String(Math.round(total / segs.length)));
    }

    // apply brings el up to job, unless el's HTML is newer.
    function apply(el, job, now) {
        if (!job || job.ID !== el.getAttribute('data-job-id')) return;
        var ahead = el.getAttribute('data-job-stage') === (job.Stage || '') && el.getAttribute('data-job-step') === (job.Step || '') &&
            job.StageDone >= Number(el.getAttribute('data-job-done'));
        if (!ahead && !newer(el, job.InventoryID)) return;
        el.querySelectorAll('[data-live-bar]').forEach(function (bar) { renderBar(bar, job); });
        el.querySelectorAll('[data-live-text]').forEach(function (t) {
            var text = progressText(job, now);
            if (t.textContent !== text) t.textContent = text;
        });
    }

    function onJob(job) {
        var inv = job.InventoryID;
        var prev = latest[inv];
        latest[inv] = job;
        receivedAt[inv] = Date.now();
        if (snapshotIDs) snapshotIDs[inv] = true;
        var now = serverNow();
        liveElements(inv).forEach(function (el) {
            if (stale(el, job)) refresh(el);
            else apply(el, job, now);
        });
        // The connect snapshot repeats what the page already shows.
        var changed = prev ? prev.ID !== job.ID || prev.State !== job.State : !liveElements(inv).some(function (el) { return !stale(el, job); });
        if (changed) {
            groups(configOf(inv)).forEach(function (g) { refresh(g); });
            refreshAny();
        }
        announceEnd(job);
    }

    // The connect snapshot carries only jobs whose run is still in
    // progress (a terminal one only while its final state is being
    // written), so a build seen in an end state ended while this page
    // watched it or as it connected.
    var ENDS = { succeeded: 'Build finished', failed: 'Build failed', cancelled: 'Build cancelled' };
    var announced = {}; // job id -> its end was announced
    var pendingNews = [];
    function announceEnd(job) {
        var what = job.Kind === 'build' && ENDS[job.State];
        if (!what || announced[job.ID]) return;
        announced[job.ID] = true;
        pendingNews.push(what + ': ' + runName(job.InventoryID));
        if (pendingNews.length > 1) return;
        // Builds ending together are read as one message.
        setTimeout(function () {
            var region = document.querySelector('[data-live-announce]');
            if (region) region.textContent = pendingNews.join('. ');
            pendingNews = [];
        }, 100);
    }

    // runName is "<source>/<inventory> <run>", the run as the pages
    // show it (humanfmt.RunTimestamp): 2026-01-02T03-04Z reads
    // "2026-01-02 03:04 UTC".
    function runName(inv) {
        var parts = String(inv).split('/');
        if (parts.length !== 3) return String(inv);
        var m = /^(\d{4}-\d{2}-\d{2})T(\d{2})-(\d{2})(?:-\d{2})?Z$/.exec(parts[2]);
        return parts[0] + '/' + parts[1] + ' ' + (m ? m[1] + ' ' + m[2] + ':' + m[3] + ' UTC' : parts[2]);
    }

    function refreshAny() {
        document.querySelectorAll('[data-live-any]').forEach(function (el) { refresh(el, 400); });
    }

    // onListing: configuration cfg's runs in S3 changed; without one, any
    // may have.
    function onListing(cfg) {
        if (!cfg) { refreshAll(); return; }
        var shown = groups(cfg);
        if (!shown.length) shown = Array.prototype.slice.call(document.querySelectorAll('[data-live-list]'));
        shown.forEach(function (el) { refresh(el); });
        var drawer = document.getElementById('run-drawer-body');
        if (drawer && configOf(drawer.getAttribute('data-live-inv')) === cfg) refresh(drawer);
        refreshAny();
    }

    // onSynced runs once the connect snapshot is complete: any element
    // still showing a live job the server no longer reports finished
    // while we were not connected.
    function onSynced(now) {
        if (!isNaN(now)) skew = now - Date.now();
        var live = snapshotIDs || {};
        snapshotIDs = null;
        document.querySelectorAll('[data-live-inv]').forEach(function (el) {
            if (LIVE[el.getAttribute('data-job-state')] && !live[el.getAttribute('data-live-inv')]) refresh(el);
        });
        if (missed) refreshAll();
        missed = false;
        render();
    }

    // setConnected records the stream's state; the notice appears only
    // once it has been down a few seconds, so a reconnect blip doesn't
    // flash it, and never while the stream is closed on purpose. The
    // timer is armed once per outage: the browser retries a dropped
    // stream every couple of seconds, each retry failing with another
    // error, and re-arming on each would keep the notice from showing.
    function setConnected(on) {
        connected = on;
        if (on || paused) {
            clearTimeout(statusTimer);
            statusTimer = null;
            showStatus(false);
        } else if (statusTimer === null) {
            statusTimer = setTimeout(function () { showStatus(true); }, 3000);
        }
    }

    function showStatus(down) {
        document.querySelectorAll('[data-live-status]').forEach(function (el) {
            el.hidden = !down;
        });
    }

    function connect() {
        retryTimer = null;
        if (paused) return;
        var es = source = new EventSource(base + '/api/jobs/stream');
        es.addEventListener('open', function () {
            retryMs = 2000;
            snapshotIDs = {};
            setConnected(true);
        });
        es.addEventListener('job', function (e) {
            try { onJob(JSON.parse(e.data)); } catch (_) { /* malformed frame: skip */ }
        });
        es.addEventListener('inventory', function (e) {
            try { refreshRun(JSON.parse(e.data).InventoryID); } catch (_) { /* skip */ }
        });
        es.addEventListener('listing', function (e) {
            try { onListing(JSON.parse(e.data).Config); } catch (_) { /* skip */ }
        });
        es.addEventListener('synced', function (e) {
            var now = NaN;
            try { now = Date.parse(JSON.parse(e.data).Now); } catch (_) { /* no clock */ }
            onSynced(now);
        });
        es.addEventListener('error', function () {
            if (source !== es) return;
            missed = true;
            setConnected(false);
            // The browser retries a dropped stream by itself; a refused
            // one (429, 5xx) is closed for good, so retry it here.
            if (es.readyState === EventSource.CLOSED) {
                source = null;
                retryTimer = setTimeout(connect, retryMs);
                retryMs = Math.min(retryMs * 2, 60000);
            }
        });
    }

    function pause() {
        paused = missed = true;
        clearTimeout(retryTimer);
        retryTimer = null;
        if (source) source.close();
        source = null;
        setConnected(false);
    }

    function resume() {
        paused = false;
        retryMs = 2000;
        connect();
    }

    // Remember when each piece of HTML was asked for (askedAt).
    document.body.addEventListener('htmx:beforeRequest', function (e) { e.detail.xhr._asked = Date.now(); });

    // New or swapped-in content: bring it up to date with what the
    // stream has said since its HTML was requested. afterSwap runs in
    // the same task as the swap, before the browser paints, so the
    // server-rendered progress line and clocks never flash.
    function reconcile() {
        var now = serverNow();
        document.querySelectorAll('[data-live-inv]').forEach(function (el) {
            var inv = el.getAttribute('data-live-inv');
            var job = latest[inv];
            if (!job) return;
            if (!stale(el, job)) apply(el, job, now);
            else if (newer(el, inv)) refresh(el);
        });
        // htmx drops a request queued on a block that got replaced.
        document.querySelectorAll('[data-background-refresh][id]').forEach(function (b) {
            if (wantedAt[b.id] >= askedAt(b)) ask(b);
        });
        tickElapsed(document, now);
    }
    document.body.addEventListener('htmx:afterSwap', function (e) {
        // Out-of-band elements come first, when the replaced target is
        // already in place.
        [e.target, document.getElementById(e.detail.target.id)].forEach(function (el) {
            if (el && e.detail.xhr) el._asked = e.detail.xhr._asked;
        });
        reconcile();
    });

    // A run's buttons swap nothing: refresh what shows the run.
    document.body.addEventListener('htmx:afterRequest', function (e) {
        var run = e.detail.successful && e.detail.elt.closest('[data-run]');
        if (run) refreshRun(run.getAttribute('data-run'));
        setTimeout(refocus, 0);
    });

    // An inventory that is no longer listed: drop its card.
    document.body.addEventListener('htmx:responseError', function (e) {
        var list = document.querySelector('[data-live-list]');
        if (list && e.detail.xhr.status === 404 && e.detail.elt.hasAttribute('data-run-group')) refresh(list);
    });

    // A control that a refresh replaced or a request disabled drops focus
    // to the page. Put it back on the same control or, when that is gone,
    // on the first one of the row or block it was in.
    var focused = null; // ids of the last focused control and what holds it
    document.addEventListener('focusin', function (e) {
        focused = [];
        for (var el = e.target; el && el.id !== 'main-content'; el = el.parentElement) {
            if (el.id) focused.push(el.id);
        }
    });
    document.addEventListener('pointerdown', function () { focused = null; }, true);
    function refocus() {
        if (!focused || document.activeElement !== document.body) return;
        for (var i = 0; i < focused.length; i++) {
            var el = document.getElementById(focused[i]);
            if (!el || el.hidden) continue;
            var to = el.matches('a[href], button, input, summary') ? el : el.querySelector('a[href], button:not(:disabled)');
            if (!to || to.disabled) continue;
            to.focus({ preventScroll: true });
            return;
        }
    }
    document.body.addEventListener('htmx:afterSettle', refocus);

    function tickElapsed(root, now) {
        if (skew === null) return; // the server's own text is right until then
        (root || document).querySelectorAll('[data-elapsed-since]').forEach(function (el) {
            var t = Date.parse(el.getAttribute('data-elapsed-since'));
            if (isNaN(t)) return;
            var text = formatDuration(Math.max(0, now - t));
            if (el.textContent !== text) el.textContent = text;
        });
        (root || document).querySelectorAll('[data-deadline]').forEach(function (el) {
            var t = Date.parse(el.getAttribute('data-deadline'));
            if (isNaN(t)) return;
            var text = t > now ? formatETA(t - now) : '';
            if (el.textContent !== text) el.textContent = text;
        });
    }

    function render() {
        var now = serverNow();
        tickElapsed(document, now);
        document.querySelectorAll('[data-live-inv]').forEach(function (el) {
            var job = latest[el.getAttribute('data-live-inv')];
            if (job && LIVE[job.State]) apply(el, job, now);
        });
    }

    // Once a second: tick clocks, count ETAs down, and while the stream
    // is down, poll anything still showing a live job.
    var tick = 0;
    setInterval(function () {
        render();
        tick++;
        if (!connected && !paused && tick % 5 === 0) {
            document.querySelectorAll('[data-live-inv]').forEach(function (el) {
                if (LIVE[el.getAttribute('data-job-state')]) refresh(el);
            });
        }
    }, 1000);

    document.addEventListener('visibilitychange', function () {
        if (document.hidden) pause();
        else if (paused) resume();
    });
    reconcile();
    if (document.hidden) pause();
    else connect();
})();
