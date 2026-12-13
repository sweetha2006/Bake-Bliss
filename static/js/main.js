/* ==========================================================================
   Bake & Bliss - main.js
   Site-wide UI: sticky header, mobile menu, search, toasts, gallery filters,
   form validation helpers, and JSON form submission to the Flask API.
   ========================================================================== */
(function () {
  'use strict';
  const $ = (s, r) => (r || document).querySelector(s);
  const $$ = (s, r) => Array.from((r || document).querySelectorAll(s));

  /* ---------- Toast ---------- */
  window.BBToast = function (msg) {
    const root = $('#toast-root'); if (!root) return;
    const t = document.createElement('div');
    t.className = 'toast';
    t.innerHTML = '<i class="fa-solid fa-circle-check"></i> ';
    t.appendChild(document.createTextNode(msg));
    root.appendChild(t);
    requestAnimationFrame(() => t.classList.add('show'));
    setTimeout(() => { t.classList.remove('show'); setTimeout(() => t.remove(), 300); }, 2400);
  };

  /* ---------- Sticky header shadow ---------- */
  const header = $('#siteHeader');
  const onScroll = () => header && header.classList.toggle('scrolled', window.scrollY > 10);
  window.addEventListener('scroll', onScroll, { passive: true }); onScroll();

  /* ---------- Mobile menu ---------- */
  const burger = $('#navToggle'), links = $('#navLinks');
  if (burger && links) {
    burger.addEventListener('click', () => {
      const open = links.classList.toggle('open');
      burger.classList.toggle('open', open);
      burger.setAttribute('aria-expanded', open);
      document.body.classList.toggle('no-scroll', open);
    });
    links.addEventListener('click', e => { if (e.target.closest('a')) { links.classList.remove('open'); burger.classList.remove('open'); document.body.classList.remove('no-scroll'); } });
  }

  /* ---------- Search overlay ---------- */
  const overlay = $('#searchOverlay'), sInput = $('#searchInput'), sResults = $('#searchResults');
  function openSearch() { overlay.hidden = false; sInput.value = ''; renderSearch(''); setTimeout(() => sInput.focus(), 30); }
  function closeSearch() { overlay.hidden = true; }
  function renderSearch(q) {
    q = q.trim().toLowerCase();
    const list = window.BB.products.filter(p => !q || p.name.toLowerCase().includes(q) || p.category.includes(q)).slice(0, 6);
    sResults.innerHTML = list.length ? list.map(p => `
      <li><a href="${window.BB.urls.detail.replace('__SLUG__', p.slug)}">
        <img src="${window.BB.urls.image.replace('__IMAGE__', p.image || (p.slug + '.svg'))}" alt="" width="48" height="48">
        <span>${p.name}</span><strong>₹${p.price}</strong></a></li>`).join('')
      : '<li class="search-none">No cakes found. Try "chocolate" or "fruit".</li>';
  }
  if (overlay) {
    $('#searchToggle').addEventListener('click', openSearch);
    $('#searchClose').addEventListener('click', closeSearch);
    overlay.addEventListener('click', e => { if (e.target === overlay) closeSearch(); });
    sInput.addEventListener('input', () => renderSearch(sInput.value));
    document.addEventListener('keydown', e => { if (e.key === 'Escape') closeSearch(); });
  }

  /* ---------- Footer year ---------- */
  const y = $('#year'); if (y) y.textContent = new Date().getFullYear();

  /* ---------- Copy offer code ---------- */
  document.addEventListener('click', e => {
    const b = e.target.closest('.copy-code'); if (!b) return;
    const code = b.dataset.copy;
    (navigator.clipboard ? navigator.clipboard.writeText(code) : Promise.reject()).catch(() => {}).finally(() => window.BBToast('Code ' + code + ' copied'));
  });

  /* ---------- Gallery filter + sort (cakes.html) ---------- */
  const grid = $('#productGrid');
  if (grid) {
    const chips = $$('.chip'), sort = $('#sortSelect'), emptyState = $('#emptyState');
    const cards = $$('.product-card', grid);
    const meta = c => { const p = window.BB.products.find(x => x.name.toLowerCase() === c.dataset.name); return p; };
    function apply() {
      const active = ($('.chip.active') || {}).dataset ? $('.chip.active').dataset.filter : 'all';
      let shown = 0;
      cards.forEach(c => {
        const ok = active === 'all' || c.dataset.cat.split(' ').includes(active);
        c.hidden = !ok; if (ok) shown++;
      });
      emptyState.hidden = shown !== 0;
      const v = sort.value;
      const sorted = cards.slice().sort((a, b) => {
        const A = meta(a), B = meta(b);
        if (v === 'price-asc') return A.price - B.price;
        if (v === 'price-desc') return B.price - A.price;
        if (v === 'rating') return B.rating - A.rating;
        return A.id - B.id;
      });
      sorted.forEach(c => grid.appendChild(c));
    }
    chips.forEach(ch => ch.addEventListener('click', () => { chips.forEach(x => x.classList.remove('active')); ch.classList.add('active'); apply(); }));
    sort.addEventListener('change', apply);
    apply();
  }

  /* ---------- Count-up numbers (about page) ---------- */
  const counters = $$('[data-count]');
  if (counters.length && 'IntersectionObserver' in window) {
    const io = new IntersectionObserver(entries => entries.forEach(en => {
      if (!en.isIntersecting) return; io.unobserve(en.target);
      const el = en.target, end = +el.dataset.count, t0 = performance.now();
      (function tick(t) { const p = Math.min(1, (t - t0) / 1200); el.textContent = Math.round(end * p).toLocaleString('en-IN'); if (p < 1) requestAnimationFrame(tick); })(t0);
    }), { threshold: .4 });
    counters.forEach(c => io.observe(c));
  } else counters.forEach(c => c.textContent = c.dataset.count);

  /* ---------- Reveal on scroll ---------- */
  if ('IntersectionObserver' in window) {
    const ro = new IntersectionObserver(es => es.forEach(e => { if (e.isIntersecting) { e.target.classList.add('in'); ro.unobserve(e.target); } }), { threshold: .12 });
    $$('.card, .feature, .offer-card, .review, .cat-tile, .split > *').forEach(el => { el.classList.add('reveal'); ro.observe(el); });
  }

  /* ======================================================================
     Form validation + JSON submit (used by contact, login, register)
     Exposed as window.BBForms so checkout.js can reuse it.
     ====================================================================== */
  const rules = {
    required: (v, el) => el.required && !v.trim() ? 'This field is required' : '',
    minlength: (v, el) => v && el.minLength > 0 && v.trim().length < el.minLength ? 'Enter at least ' + el.minLength + ' characters' : '',
    maxlength: (v, el) => v && el.maxLength > 0 && v.length > el.maxLength ? 'Enter no more than ' + el.maxLength + ' characters' : '',
    range: (v, el) => {
      if (!v || !['number', 'date'].includes(el.type)) return '';
      const value = el.type === 'date' ? Date.parse(v) : Number(v);
      const min = el.min ? (el.type === 'date' ? Date.parse(el.min) : Number(el.min)) : null;
      const max = el.max ? (el.type === 'date' ? Date.parse(el.max) : Number(el.max)) : null;
      if (min !== null && value < min) return 'Choose a value on or after ' + el.min;
      if (max !== null && value > max) return 'Choose a value on or before ' + el.max;
      return '';
    },
    email: (v, el) => el.type === 'email' && v && !/^[^\s@]+@[^\s@]+\.[^\s@]{2,}$/.test(v) ? 'Enter a valid email address' : '',
    phone: (v, el) => el.type === 'tel' && v && !/^[6-9]\d{9}$/.test(v) ? 'Enter a valid 10-digit mobile number' : '',
    match: (v, el) => el.dataset.match && v !== document.getElementById(el.dataset.match).value ? 'Passwords do not match' : ''
  };
  function validateField(el) {
    let msg = '';
    for (const r of Object.values(rules)) { msg = r(el.value, el); if (msg) break; }
    const box = el.closest('.field'), err = box && box.querySelector('.error');
    if (box) box.classList.toggle('invalid', !!msg);
    if (err) err.textContent = msg;
    el.setAttribute('aria-invalid', !!msg);
    return !msg;
  }
  function validateForm(form) {
    const fields = $$('input:not([type=radio]):not([disabled]), select, textarea', form).filter(f => f.closest('.field'));
    const results = fields.map(validateField);
    const firstBad = fields.find(f => f.getAttribute('aria-invalid') === 'true');
    if (firstBad) firstBad.focus();
    return results.every(Boolean);
  }
  function liveValidate(form) {
    form.addEventListener('blur', e => { if (e.target.closest('.field') && e.target.matches('input,select,textarea')) validateField(e.target); }, true);
    form.addEventListener('input', e => {
      if (e.target.type === 'tel') e.target.value = e.target.value.replace(/\D/g, '').slice(0, 10); // digits only
      if (e.target.closest('.field.invalid')) validateField(e.target);
    });
  }
  function setStatus(form, msg, ok) {
    const s = $('.form-status', form); if (!s) return;
    s.textContent = msg; s.className = 'form-status ' + (ok ? 'ok' : 'bad');
  }
  async function postJSON(url, data) {
    const res = await fetch(url, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json'
      },
      body: JSON.stringify(data)
    });

    const result = await res.json();

    if (!res.ok || result.ok === false) {
      throw new Error(result.message || 'Request failed');
    }

    return result;
  }
  window.BBForms = { validateForm, liveValidate, setStatus, postJSON };

  // Generic handler for forms marked data-api-form="contact|login|register"
  const endpoints = { contact: 'apiContact', login: 'apiLogin', register: 'apiRegister' };
  const okMsg = {
    contact: 'Thank you! We will get back to you shortly.',
    login: 'Login successful!'
  };
  $$('form[data-api-form]').forEach(form => {
    liveValidate(form);
    form.addEventListener('submit', async e => {
      e.preventDefault();
      if (!validateForm(form)) { setStatus(form, 'Please fix the highlighted fields.', false); return; }
      const kind = form.dataset.apiForm;
      const data = Object.fromEntries(new FormData(form).entries()); delete data.confirm;
      const btn = $('button[type=submit]', form); btn.disabled = true;
      try {
        const result = await postJSON(
          window.BB.urls[endpoints[kind]],
          data
        );

        setStatus(form, result.message || 'Successful!', true);

        if (kind === 'login') {
          window.location.assign(result.redirect_url || '/');
        } else {
          form.reset();
        }
      } catch (err) {
        setStatus(form, err.message || 'Something went wrong. Please try again.', false);
      }
      btn.disabled = false;
    });
  });
})();
