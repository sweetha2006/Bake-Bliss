/* ==========================================================================
   Bake & Bliss - checkout.js
   Order summary, validation, placeholder payment UI and JSON order submit.
   POSTs checkout details to Flask, which validates MySQL prices/stock and publishes to Kafka.
   ========================================================================== */
(function () {
  'use strict';
  const form = document.getElementById('checkoutForm');
  if (!form) return;

  const $ = (s, r) => (r || document).querySelector(s);
  const cakeSel = $('#co-cake'), qtyInput = $('#co-qty'), dateInput = $('#co-date');
  const itemsList = $('#checkoutItems');
  const { validateForm, liveValidate, setStatus, postJSON } = window.BBForms;
  const inr = BBCart.inr;

  /* Delivery date: tomorrow-or-later is not required; allow today, max 60 days ahead */
  const iso = d => new Date(d.getTime() - d.getTimezoneOffset() * 60000).toISOString().slice(0, 10);
  const today = new Date(), max = new Date(); max.setDate(max.getDate() + 60);
  dateInput.min = iso(today); dateInput.max = iso(max);

  /* ---------- Which items are being ordered? ---------- */
  function currentLines() {
    if (cakeSel.value) {
      const p = BBCart.productById(cakeSel.value);
      const qty = Math.max(1, Math.min(10, parseInt(qtyInput.value, 10) || 1));
      return [{ product: p, qty, weight: '500 g', message: '', unit: p.price, lineTotal: p.price * qty }];
    }
    return BBCart.lines();
  }

  function render() {
    const ls = currentLines();
    itemsList.innerHTML = ls.length ? ls.map(l => `
      <li><img src="${window.BB.urls.image.replace('__IMAGE__', l.product.image || (l.product.slug + '.svg'))}" alt="" width="52" height="52">
        <div><strong>${BBCart.escapeHtml(l.product.name)}</strong><small>${BBCart.escapeHtml(l.weight)} &times; ${l.qty}</small></div>
        <span>${inr(l.lineTotal)}</span></li>`).join('')
      : '<li class="search-none">Your cart is empty. <a href="' + window.BB.urls.cakes + '">Choose a cake</a> or select one on the left.</li>';
    BBCart.renderSummary(ls);
  }

  cakeSel.addEventListener('change', () => { qtyInput.disabled = !cakeSel.value; render(); });
  qtyInput.addEventListener('input', render);
  document.addEventListener('cart:changed', render);
  render();

  /* ---------- Placeholder payment UI ---------- */
  const panel = $('#payPanel');
  function showPay() {
    const m = form.payment.value;
    panel.hidden = m === 'cod';
    panel.querySelectorAll('[data-pay]').forEach(el => el.hidden = el.dataset.pay !== m);
  }
  form.querySelectorAll('input[name=payment]').forEach(r => r.addEventListener('change', showPay));
  showPay();

  /* ---------- Validate + submit ---------- */
  liveValidate(form);
  form.addEventListener('submit', async e => {
    e.preventDefault();
    const ls = currentLines();
    if (!ls.length) { setStatus(form, 'Your cart is empty. Please add a cake first.', false); return; }
    if (!validateForm(form)) { setStatus(form, 'Please fix the highlighted fields.', false); return; }

    // Product prices, totals and timestamps are authoritative on the Flask server.
    const f = new FormData(form);
    const payload = {
      customer: { name: f.get('name').trim(), phone: f.get('phone'), email: f.get('email').trim(), address: f.get('address').trim() },
      delivery: { date: f.get('delivery_date'), time: f.get('delivery_time'), instructions: (f.get('instructions') || '').trim() },
      payment_method: f.get('payment'),
      items: ls.map(l => ({ product_id: l.product.id, weight: l.weight, message: l.message, quantity: l.qty }))
    };

    const btn = $('#placeOrder'); btn.disabled = true; btn.innerHTML = '<i class="fa-solid fa-spinner fa-spin"></i> Placing order...';
    try {
      const res = await postJSON(form.dataset.action, payload);
      if (!cakeSel.value) BBCart.clear(); // only empty the cart if the order came from it
      $('#orderId').textContent = res.order_id;
      form.closest('.checkout-layout').hidden = true;
      $('#orderSuccess').hidden = false;
      window.scrollTo({ top: 0, behavior: 'smooth' });
    } catch (err) {
      setStatus(form, err.message || 'Could not place the order. Please try again.', false);
      btn.disabled = false; btn.innerHTML = '<i class="fa-solid fa-lock"></i> Place Order';
    }
  });
})();
