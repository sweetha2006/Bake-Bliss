/* ==========================================================================
   Bake & Bliss - cart.js
   Cart store + cart page rendering. Data persists in localStorage.
   Depends on window.BB (products, delivery rules, urls) set in base.html.
   Later: swap the load/save functions for calls to a Flask cart API.
   ========================================================================== */
(function () {
  'use strict';

  const STORAGE_KEY = 'bb_cart_v1';
  const MAX_QTY = 10;

  /* ---------- helpers ---------- */
  const inr = n => '₹' + Number(n).toLocaleString('en-IN');
  const productById = id => window.BB.products.find(p => p.id === Number(id));
  const urlFor = (tpl, slug) => tpl.replace('__SLUG__', slug);
  const imageFor = product => window.BB.urls.image.replace('__IMAGE__', product.image || (product.slug + '.svg'));
  const escapeHtml = s => String(s).replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));

  /* ---------- storage ---------- */
  function load() {
    try {
      const data = JSON.parse(localStorage.getItem(STORAGE_KEY));
      return Array.isArray(data) ? data : [];
    } catch (e) { return []; }
  }
  function save(items) {
    try { localStorage.setItem(STORAGE_KEY, JSON.stringify(items)); } catch (e) { /* private mode */ }
    updateBadge();
    document.dispatchEvent(new CustomEvent('cart:changed'));
  }

  /* A cart line = same cake + same weight + same cake message */
  const lineKey = (id, o) => [id, o.weight || '', o.message || ''].join('|');

  /* ---------- actions ---------- */
  function add(id, qty, opts) {
    const p = productById(id);
    if (!p) return;
    opts = opts || {};
    const items = load();
    const weight = opts.weight || (p.weights && p.weights[0]) || '500 g';
    const multiplier = opts.multiplier || 1;
    const key = lineKey(p.id, { weight, message: opts.message });
    const found = items.find(i => i.key === key);
    if (found) found.qty = Math.min(MAX_QTY, found.qty + (qty || 1));
    else items.push({ key, id: p.id, qty: Math.min(MAX_QTY, qty || 1), weight, multiplier, message: opts.message || '' });
    save(items);
    if (window.BBToast) window.BBToast(p.name + ' added to cart');
  }

  function setQty(key, qty) {
    let items = load();
    const it = items.find(i => i.key === key);
    if (!it) return;
    it.qty = Math.max(0, Math.min(MAX_QTY, qty));
    items = items.filter(i => i.qty > 0);
    save(items);
  }
  function remove(key) { save(load().filter(i => i.key !== key)); }
  function clear() { save([]); }

  /* ---------- calculations ---------- */
  function lines() {
    return load().map(i => {
      const p = productById(i.id);
      if (!p) return null;
      const unit = p.price * (i.multiplier || 1);
      return Object.assign({}, i, { product: p, unit, lineTotal: unit * i.qty });
    }).filter(Boolean);
  }
  function totals(customLines) {
    const ls = customLines || lines();
    const subtotal = ls.reduce((s, l) => s + l.lineTotal, 0);
    const { charge, free_above } = window.BB.delivery;
    const delivery = subtotal === 0 ? 0 : (subtotal >= free_above ? 0 : charge);
    return { subtotal, delivery, total: subtotal + delivery, freeAbove: free_above };
  }
  function count() { return load().reduce((s, i) => s + i.qty, 0); }

  /* ---------- UI: badge + summary ---------- */
  function updateBadge() {
    const c = count();
    document.querySelectorAll('[data-cart-count]').forEach(el => {
      el.textContent = c;
      el.classList.toggle('is-empty', c === 0);
    });
  }

  function renderSummary(customLines) {
    const t = totals(customLines);
    const set = (sel, val) => document.querySelectorAll(sel).forEach(el => el.textContent = val);
    set('[data-cart-subtotal]', inr(t.subtotal));
    set('[data-cart-delivery]', t.subtotal === 0 ? inr(0) : (t.delivery === 0 ? 'FREE' : inr(t.delivery)));
    set('[data-cart-total]', inr(t.total));
    const note = t.subtotal === 0 ? '' :
      (t.delivery === 0 ? 'You get free delivery!' :
        'Add ' + inr(t.freeAbove - t.subtotal) + ' more for free delivery.');
    set('[data-cart-note]', note);
  }

  /* ---------- UI: cart page ---------- */
  function renderCartPage() {
    const list = document.getElementById('cartItems');
    if (!list) return;
    const summary = document.getElementById('cartSummary');
    const empty = document.getElementById('cartEmpty');
    const ls = lines();

    const isEmpty = ls.length === 0;
    list.hidden = summary.hidden = isEmpty;
    empty.hidden = !isEmpty;
    list.closest('.cart-layout').hidden = isEmpty;

    list.innerHTML = ls.map(l => `
      <article class="cart-item" data-key="${escapeHtml(l.key)}">
        <a href="${urlFor(window.BB.urls.detail, l.product.slug)}"><img src="${imageFor(l.product)}" alt="${escapeHtml(l.product.name)}" width="110" height="110"></a>
        <div class="cart-item__info">
          <h3><a href="${urlFor(window.BB.urls.detail, l.product.slug)}">${escapeHtml(l.product.name)}</a></h3>
          <p class="cart-item__meta">${escapeHtml(l.weight)}${l.message ? ' &middot; &ldquo;' + escapeHtml(l.message) + '&rdquo;' : ''}</p>
          <p class="cart-item__price">${inr(l.unit)} each</p>
        </div>
        <div class="qty">
          <button type="button" data-act="dec" aria-label="Decrease quantity">&minus;</button>
          <input type="number" value="${l.qty}" min="1" max="${MAX_QTY}" data-act="set" aria-label="Quantity">
          <button type="button" data-act="inc" aria-label="Increase quantity">+</button>
        </div>
        <strong class="cart-item__total">${inr(l.lineTotal)}</strong>
        <button type="button" class="cart-item__remove" data-act="remove" aria-label="Remove ${escapeHtml(l.product.name)}"><i class="fa-regular fa-trash-can"></i></button>
      </article>`).join('');
    renderSummary(ls);
  }

  /* ---------- events ---------- */
  document.addEventListener('click', e => {
    // Add-to-cart buttons anywhere on the site
    const addBtn = e.target.closest('[data-add-to-cart]');
    if (addBtn) { add(addBtn.dataset.addToCart, 1); return; }

    // Cart page controls
    const act = e.target.closest('[data-act]');
    const row = e.target.closest('.cart-item');
    if (act && row) {
      const key = row.dataset.key;
      const it = load().find(i => i.key === key);
      if (!it) return;
      if (act.dataset.act === 'inc') setQty(key, it.qty + 1);
      if (act.dataset.act === 'dec') setQty(key, it.qty - 1);
      if (act.dataset.act === 'remove') { remove(key); if (window.BBToast) window.BBToast('Item removed'); }
      return;
    }
    if (e.target.closest('#clearCart')) { clear(); }
  });
  document.addEventListener('change', e => {
    const input = e.target.closest('input[data-act="set"]');
    const row = e.target.closest('.cart-item');
    if (input && row) setQty(row.dataset.key, parseInt(input.value, 10) || 1);
  });
  document.addEventListener('cart:changed', renderCartPage);
  window.addEventListener('storage', e => { if (e.key === STORAGE_KEY) { updateBadge(); renderCartPage(); } }); // other tabs
  document.addEventListener('DOMContentLoaded', updateBadge);

  /* ---------- public API ---------- */
  window.BBCart = { add, setQty, remove, clear, lines, totals, count, load, inr, renderSummary, renderCartPage, updateBadge, escapeHtml, productById };
})();
