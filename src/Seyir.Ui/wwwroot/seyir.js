// Seyir arayüzünün tarayıcı tarafı: tema, saat dilimi ve panoya kopyalama. Tercihler yalnızca bu tarayıcıda saklanır.

const store = {
  get(key, fallback) { try { return localStorage.getItem(key) ?? fallback; } catch { return fallback; } },
  set(key, value) { try { localStorage.setItem(key, value); } catch { /* özel pencere vb. */ } },
};

const dark = theme => theme === "dark" || (theme !== "light" && matchMedia("(prefers-color-scheme: dark)").matches);

function apply(theme) {
  document.documentElement.dataset.theme = dark(theme) ? "dark" : "light";
}

/** Açılış: kayıtlı tercihler ve tarayıcının saat dilimi. */
export function init() {
  const theme = store.get("seyir.theme", "system");
  apply(theme);
  return {
    timeZone: Intl.DateTimeFormat().resolvedOptions().timeZone ?? "UTC",
    theme,
    clock: store.get("seyir.clock", "local"),
    dark: dark(theme),
  };
}

/** Tema: "system", "light" ya da "dark"; koyu görünüp görünmediğini döner. */
export function setTheme(theme) {
  store.set("seyir.theme", theme);
  apply(theme);
  return dark(theme);
}

/** Saat gösterimi: "local" ya da "utc". */
export function setClock(clock) {
  store.set("seyir.clock", clock);
}

/** Panoya kopyalar; güvenli olmayan bağlamda (http + uzak adres) eski yönteme düşer. */
export async function copy(text) {
  if (navigator.clipboard && window.isSecureContext) {
    await navigator.clipboard.writeText(text);
    return true;
  }
  const area = document.createElement("textarea");
  area.value = text;
  area.setAttribute("readonly", "");
  area.style.position = "fixed";
  area.style.opacity = "0";
  document.body.appendChild(area);
  area.select();
  const ok = document.execCommand("copy");
  area.remove();
  return ok;
}
