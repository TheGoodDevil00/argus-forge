const ORDERS_KEY = "argus.edge.orders.v1";
const SETTINGS_KEY = "argus.edge.settings.v1";
const THEME_KEY = "argus.edge.theme.v1";
const MAX_ORDERS = 200;

function read(key, fallback) {
  try {
    const raw = localStorage.getItem(key);
    return raw ? JSON.parse(raw) : fallback;
  } catch {
    return fallback;
  }
}

function write(key, value) {
  try {
    localStorage.setItem(key, JSON.stringify(value));
  } catch {
    /* Storage can be unavailable in private mode or full. The UI still works in memory. */
  }
}

export function loadOrders() {
  const value = read(ORDERS_KEY, []);
  if (!Array.isArray(value)) return [];
  return value
    .filter((order) => order && typeof order === "object" && order.id != null)
    .slice(0, MAX_ORDERS);
}

export function saveOrders(orders) {
  write(ORDERS_KEY, (orders || []).slice(0, MAX_ORDERS));
}

export function clearOrders() {
  try {
    localStorage.removeItem(ORDERS_KEY);
  } catch {
    /* no-op */
  }
}

export function loadSettings() {
  const value = read(SETTINGS_KEY, {});
  return value && typeof value === "object" && !Array.isArray(value) ? value : {};
}

export function saveSettings(settings) {
  write(SETTINGS_KEY, settings || {});
}

export function loadTheme() {
  try {
    return localStorage.getItem(THEME_KEY);
  } catch {
    return null;
  }
}

export function saveTheme(theme) {
  try {
    localStorage.setItem(THEME_KEY, theme);
  } catch {
    /* no-op */
  }
}
