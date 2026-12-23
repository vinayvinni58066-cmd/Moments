// Shared Movie Magic frontend utilities
window.MovieMagic = {
  getSelectedCity() {
    return localStorage.getItem('mm_city') || 'All';
  },
  setSelectedCity(city) {
    localStorage.setItem('mm_city', city);
  },
  showToast(message, type = 'info') {
    const container = document.getElementById('toast-container');
    if (!container) return;
    const el = document.createElement('div');
    el.className = `toast ${type}`;
    el.textContent = message;
    container.appendChild(el);
    setTimeout(() => {
      el.remove();
    }, 4200);
  },
  async api(url, options = {}) {
    const opts = {
      headers: { 'Content-Type': 'application/json', ...(options.headers || {}) },
      ...options,
    };
    const res = await fetch(url, opts);
    let data = {};
    try {
      data = await res.json();
    } catch (_) {
      data = {};
    }
    if (!res.ok) {
      throw new Error(data.error || `Request failed (${res.status})`);
    }
    return data;
  },
};

document.addEventListener('DOMContentLoaded', () => {
  const globalCity = document.getElementById('global-city-select');
  if (globalCity) {
    const saved = MovieMagic.getSelectedCity();
    if (saved) globalCity.value = saved;
    globalCity.addEventListener('change', (e) => {
      MovieMagic.setSelectedCity(e.target.value);
      window.dispatchEvent(new CustomEvent('mm:cityChanged', { detail: e.target.value }));
    });
  }
});
