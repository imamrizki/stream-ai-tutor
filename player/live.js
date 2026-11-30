/* Live mode (prototype): stream ops from /api/stream and draw each one as soon as it is complete.
   Loaded after the player's main script, so it reuses its globals: doOp, getState, resetBoard, objs,
   S, cursor, TOKEN, wait, renderChips, $, tr. A student interruption aborts the stream, cancels the
   animation in flight, sends the question plus the current board state, and draws the continuation. */
(function () {
  const L = { run: 0, ctrl: null, busy: false, current: null, queue: [], wake: null, t0: 0, marks: {} };

  /* ── incremental op extractor: same depth rules as bench/common.py OpScanner
        (root 1, step 2, op 3) but it returns the parsed objects ── */
  function Scanner() {
    let depth = 0, inStr = false, esc = false, buf = '', stepStart = -1, opStart = -1, sawOp = false, stepNo = 0;
    return {
      feed(text, emit) {
        for (const ch of text) {
          const i = buf.length; buf += ch;
          if (inStr) { if (esc) esc = false; else if (ch === '\\') esc = true; else if (ch === '"') inStr = false; continue; }
          if (ch === '"') { inStr = true; continue; }
          if (ch === '{') {
            depth++;
            if (depth === 2) { stepStart = i; sawOp = false; }
            if (depth === 3) {
              opStart = i;
              if (!sawOp) { sawOp = true; emit.step(++stepNo, headOf(buf.slice(stepStart, i))); }
            }
          } else if (ch === '}') {
            if (depth === 3) { try { emit.op(JSON.parse(buf.slice(opStart, i + 1)), stepNo); } catch (e) { console.warn('bad op json', e); } }
            if (depth === 2) { try { emit.stepEnd(stepNo, JSON.parse(buf.slice(stepStart, i + 1))); } catch (e) { /* partial */ } }
            depth--;
          }
        }
      }
    };
  }
  // text of a step before its "ops" array → {title, say}
  function headOf(seg) {
    const k = seg.indexOf('"ops"');
    const head = (k >= 0 ? seg.slice(0, k) : seg).replace(/[,\s]+$/, '') + '}';
    try { return JSON.parse(head); } catch (e) { return {}; }
  }

  /* ── UI ── */
  const box = document.createElement('div');
  box.id = 'live';
  box.innerHTML = '<b>' + tr('Live tutor (prototype)', '实时导师（原型）') + '</b> ' +
    '<input id="live-q" type="text" maxlength="500" placeholder="' + tr('Ask a question, e.g. "Explain the quadratic formula"', '输入问题') + '">' +
    '<button id="live-ask" class="pri">' + tr('Ask', '提问') + '</button>' +
    '<button id="live-int" disabled>' + tr('Interrupt & ask', '打断并提问') + '</button>' +
    '<button id="live-stop" disabled>' + tr('Stop', '停止') + '</button>' +
    '<div id="live-status" class="hint"></div>';
  const st = document.createElement('style');
  st.textContent = '#live{display:flex;gap:8px;align-items:center;flex-wrap:wrap;margin:0 0 10px;padding:8px 12px;background:#eceeed;border-radius:12px}' +
    '#live-q{flex:1 1 280px;font:inherit;font-size:14px;padding:5px 12px;border-radius:16px;border:1px solid #8a8a85}' +
    '#live-status{flex:1 0 100%;margin:0}';
  document.head.appendChild(st);
  $('#top').after(box);
  const setStatus = t => { $('#live-status').textContent = t; };
  const ui = busy => { L.busy = busy; $('#live-int').disabled = !busy; $('#live-stop').disabled = !busy; $('#live-ask').disabled = busy; };
  const ms = k => L.marks[k] == null ? '–' : Math.round(L.marks[k]) + ' ms';
  const mark = k => { if (L.marks[k] == null) L.marks[k] = performance.now() - L.t0; };
  const report = (mode, extra) => setStatus(mode + (extra ? ' · ' + extra : '') + ' — first byte ' + ms('byte') + ', first op received ' + ms('opRecv') + ', first op drawn ' + ms('opDrawn') + ', stream end ' + ms('end'));

  /* ── drawing queue: the stream can run ahead of the pen ── */
  function push(item) { L.queue.push(item); if (L.wake) { L.wake(); L.wake = null; } }
  const nextItem = run => new Promise(res => {
    const tick = () => { if (run !== L.run) return res(null); if (L.queue.length) return res(L.queue.shift()); L.wake = tick; };
    tick();
  });

  async function drain(run, tok, base) {
    let stepNo = 0;
    try {
      for (;;) {
        const it = await nextItem(run);
        if (!it || run !== L.run) return;
        if (it.type === 'end') return;
        if (it.type === 'step') {
          stepNo = base + it.n;
          const s = { title: it.head.title || '', say: it.head.say || '', ops: [], src: base ? 'cont' : 'main' };
          S.steps.push(s);
          $('#stitle').textContent = tr('Step ' + stepNo, '第 ' + stepNo + ' 步') + (s.title ? ': ' + s.title : '');
          $('#say').textContent = s.say; renderChips(stepNo - 1);
        } else if (it.type === 'op') {
          S.steps[S.steps.length - 1].ops.push(it.op);
          L.current = it.op.op === 'erase' ? null : { id: it.op.id };
          await doOp(it.op, stepNo, tok);
          L.current = null; mark('opDrawn');
          await wait(160, tok);
        } else if (it.type === 'stepEnd') {
          cursor = base + it.n; renderChips();
        }
      }
    } catch (e) { if (e !== CANCEL) throw e; }
  }

  /* ── one streamed request ── */
  async function stream(question, board) {
    const run = ++L.run, ctrl = L.ctrl = new AbortController();
    L.queue = []; L.marks = {}; L.t0 = performance.now(); ui(true);
    const base = board ? S.steps.length : 0, tok = TOKEN, sc = Scanner();
    let mode = '…', opsSeen = 0;
    const drawing = drain(run, tok, base);
    try {
      const r = await fetch('/api/stream', { method: 'POST', signal: ctrl.signal, headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(board ? { question, board } : { question }) });
      if (!r.ok) throw new Error('HTTP ' + r.status + ' ' + (await r.text()).slice(0, 120));
      mode = r.headers.get('X-Live-Mode') || 'live'; mark('byte');
      const rd = r.body.getReader(), dec = new TextDecoder(); let acc = '';
      for (;;) {
        const { value, done } = await rd.read();
        if (done) break;
        acc += dec.decode(value, { stream: true });
        let k;
        while ((k = acc.indexOf('\n\n')) >= 0) {
          const line = acc.slice(0, k).trim(); acc = acc.slice(k + 2);
          if (!line.startsWith('data:')) continue;
          const d = line.slice(5).trim();
          if (d === '[DONE]') continue;
          const j = JSON.parse(d);
          if (j.error) throw new Error(j.error);
          if (run !== L.run) return;
          sc.feed(j.t || '', {
            step: (n, head) => push({ type: 'step', n, head }),
            op: (op, n) => { opsSeen++; mark('opRecv'); push({ type: 'op', op, n }); },
            stepEnd: (n, full) => { const s = S.steps[base + n - 1]; if (s) { s.title = s.title || full.title || ''; s.say = s.say || full.say || ''; } push({ type: 'stepEnd', n }); }
          });
          report(mode, opsSeen + ' ops received');
        }
      }
      mark('end'); push({ type: 'end' });
      await drawing;
      if (run === L.run) { report(mode, 'done, ' + opsSeen + ' ops'); ui(false); finish(); }
    } catch (e) {
      if (e.name === 'AbortError' || run !== L.run) return;
      push({ type: 'end' }); setStatus('Error: ' + e.message); ui(false);
    }
  }
  function finish() { cursor = S.steps.length; renderChips(); syncBtn(); }

  /* ── student actions ── */
  function cancelCurrent() {
    L.run++; if (L.ctrl) L.ctrl.abort(); L.queue = []; if (L.wake) { L.wake(); L.wake = null; }
    TOKEN++;                       // stops the animation in flight (doOp/wait throw CANCEL)
    hidePen();
    // a half-drawn object would be an incomplete figure: drop it so the board state matches what the student sees
    if (L.current && objs.has(L.current.id)) { objs.get(L.current.id).g.remove(); objs.delete(L.current.id); }
    L.current = null;
    objs.forEach(o => { o.g.style.opacity = ''; });   // an erase that was fading out is cancelled
    inStep = false;
  }
  function startNew(q) {
    cancelCurrent(); resetBoard();
    S = { entry: { id: 'live', group: 'Live' }, steps: [], question: q, atStep: 0, cont: false };
    cursor = 0; renderChips(); $('#q').textContent = tr('The question: ', '问题：') + q; $('#say').textContent = ''; $('#stitle').textContent = '';
    stream(q, null);
  }
  function interrupt(q) {
    if (!S || S.entry.id !== 'live') return setStatus('Start a live lesson first.');
    cancelCurrent();
    const board = getState().objects;
    $('#q').textContent = tr('Student interrupts: ', '学生打断：') + q;
    stream(q, board);
  }
  $('#live-ask').onclick = () => { const q = $('#live-q').value.trim(); if (q) startNew(q); };
  $('#live-int').onclick = () => { const q = $('#live-q').value.trim(); if (q) interrupt(q); else setStatus('Type the question first, then press Interrupt.'); };
  $('#live-stop').onclick = () => { cancelCurrent(); ui(false); setStatus('Stopped.'); };
  $('#live-q').addEventListener('keydown', e => { if (e.key === 'Enter') (L.busy ? $('#live-int') : $('#live-ask')).click(); });

  window.__live = L;
})();
