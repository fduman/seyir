// Seyir arayüzünün tarayıcı tarafı: tema, saat dilimi, panoya kopyalama, komut paleti kısayolu, son açılan workflow'lar ve açılır
// menüler. Tercihler yalnızca bu tarayıcıda saklanır.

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

/** Metni dosya olarak indirir (ör. geçmişin JSON'u). */
export function download(name, text, type) {
  const url = URL.createObjectURL(new Blob([text], { type: type ?? "application/json" }));
  const a = document.createElement("a");
  a.href = url;
  a.download = name;
  document.body.appendChild(a);
  a.click();
  a.remove();
  setTimeout(() => URL.revokeObjectURL(url), 1000);
}

/** Kaydırılabilir kutuyu verilen yüksekliğe getirir (sanallaştırılmış listede henüz çizilmemiş satıra gitmek için). */
export function scrollBox(id, top) {
  const go = () => {
    const box = document.getElementById(id);
    if (box) {
      box.scrollTop = Math.max(0, top - box.clientHeight / 3);
    }
  };
  // Sanallaştırılmış liste ilk çizimde boyunu henüz bilmeyebilir: bir kez hemen, bir kez boy ölçüldükten sonra.
  go();
  setTimeout(go, 150);
}

/** Komut paleti: Ctrl+K / ⌘K paleti açar ya da kapatır (devre yeniden kurulunca yeni bileşen kendini yeniden kaydeder). */
let palette = null;
export function registerPalette(ref) {
  palette = ref;
}
document.addEventListener("keydown", e => {
  if ((e.ctrlKey || e.metaKey) && !e.altKey && e.key.toLowerCase() === "k") {
    e.preventDefault();
    palette?.invokeMethodAsync("Open");
  }
});

/** Son açılan workflow'lar ({ ns, id, run, type }, en yeni önde). */
export function recent() {
  try {
    const list = JSON.parse(store.get("seyir.recent", "[]"));
    return Array.isArray(list) ? list : [];
  } catch {
    return [];
  }
}

export function setRecent(list) {
  store.set("seyir.recent", JSON.stringify(list));
}

/** Açılır menüler (details.sy-menu): dışarı tıklayınca ya da Esc ile kapanır. */
document.addEventListener("click", e => {
  for (const menu of document.querySelectorAll("details.sy-menu[open]")) {
    if (!menu.contains(e.target)) menu.open = false;
  }
});
document.addEventListener("keydown", e => {
  if (e.key === "Escape") {
    for (const menu of document.querySelectorAll("details.sy-menu[open]")) menu.open = false;
  }
});

/** Kalıcı diyalog (<dialog>.showModal); Esc engellenir ve bileşenin Dismiss'ine iletilir. */
export function dialog(el, open, ref) {
  if (!el) {
    return;
  }
  el.__syRef = ref;
  if (!el.__syBound) {
    el.__syBound = true;
    el.addEventListener("cancel", e => {
      e.preventDefault();
      el.__syRef?.invokeMethodAsync("Dismiss");
    });
  }
  if (open && !el.open) {
    el.showModal();
    el.querySelector(".sy-modal__body :is(input, textarea, select)")?.focus();
  } else if (!open && el.open) {
    el.close();
  }
}
