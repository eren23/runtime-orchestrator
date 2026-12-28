// The picture of the page "Example". The texts of the steps are the list in example.md. Without this script the page shows that list.
// It is an explanation and not a recording. DispatchAction in internal/postgres/action_dispatch.go saves the message and the mark together.
'use strict';
(() => {
  const root = document.querySelector('.steps');
  if (!root) return;
  const texts = [...root.querySelectorAll('li')];
  // For each step: the number of the worker, if it is down, and where the decision and the message are.
  const steps = [
    { worker: 1, decision: 'a' },
    { worker: 1, decision: 'saved' },
    { worker: 1, down: true, decision: 'saved' },
    { worker: 2, decision: 'saved' },
    { worker: 2, decision: 'saved', message: 'inbox' },
    { worker: 2, down: true, decision: 'saved', message: 'inbox' },
    { worker: 3, decision: 'saved', message: 'inbox' },
    { worker: 3, decision: 'saved', message: 'b' },
  ];
  if (texts.length !== steps.length) throw new Error('example.md and visuals.js have a different number of steps');
  const places = { a: [75, 62], saved: [225, 206], inbox: [415, 206], b: [565, 62] };
  const token = (name) => `<g class="token ${name}"><rect x="-24" y="-14" width="48" height="28" rx="7"/><text y="5">42</text></g>`;
  root.insertAdjacentHTML('afterbegin', `
    <svg viewBox="0 0 640 246" role="img" aria-label="Agent A, a worker, the database and agent B. The text of the step says what changes.">
      <line x1="140" x2="255" y1="48" y2="48"/><line x1="385" x2="500" y1="48" y2="48"/><line x1="320" x2="320" y1="86" y2="126"/>
      <g><rect x="10" y="10" width="130" height="76" rx="8"/><text class="name" x="75" y="34">Agent A</text></g>
      <g class="worker"><rect x="255" y="10" width="130" height="76" rx="8"/><text class="name" x="320" y="34"></text><text x="320" y="66"></text></g>
      <g><rect x="500" y="10" width="130" height="76" rx="8"/><text class="name" x="565" y="34">Agent B</text></g>
      <rect x="120" y="126" width="400" height="112" rx="8"/><text class="name" x="320" y="150">Database</text>
      <rect class="slot" x="134" y="162" width="182" height="66" rx="6"/><text class="mark" x="225" y="180"></text>
      <rect class="slot" x="324" y="162" width="182" height="66" rx="6"/><text x="415" y="180">Inbox of B</text>
      ${token('message')}${token('decision')}
    </svg>
    <div class="bar"><button type="button">Back</button><button type="button">Next</button><span></span></div>`);
  root.classList.add('on');
  root.querySelector('ol').setAttribute('aria-live', 'polite');
  const worker = root.querySelector('.worker'), [name, state] = worker.querySelectorAll('text'), [back, next] = root.querySelectorAll('button');
  const put = (kind, place, shown) => {
    const node = root.querySelector(`.token.${kind}`);
    node.style.transform = `translate(${places[place].join('px,')}px)`; node.style.opacity = shown ? 1 : 0;
  };
  let at = 0;
  const show = (index) => {
    at = index;
    const step = steps[at];
    worker.classList.toggle('down', Boolean(step.down));
    name.textContent = `Worker ${step.worker}`; state.textContent = step.down ? '✕ crashed' : '';
    put('decision', step.decision, true); put('message', step.message || 'saved', step.message);
    root.querySelector('.mark').textContent = step.message ? 'A sent ✓' : 'A wants to send';
    texts.forEach((text, one) => { text.hidden = one !== at; });
    root.querySelector('.bar span').textContent = `Step ${at + 1} of ${steps.length}`;
    back.disabled = at === 0; next.textContent = at === steps.length - 1 ? 'Start again' : 'Next';
  };
  back.addEventListener('click', () => show(at - 1));
  next.addEventListener('click', () => show((at + 1) % steps.length));
  show(0);
})();
