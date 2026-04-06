const API = "/api";

const $ = (id) => document.getElementById(id);
const dropzone = $("dropzone");
const fileInput = $("file");
const meta = $("meta");
const stateEl = $("state");
const bar = $("bar");
const stats = $("stats");
const out = $("out");
const copyBtn = $("copy");
const downloadBtn = $("download");
const refineBtn = $("refineBtn");
const refined = $("refined");

let fullText = "";
let es = null;
let t0 = 0;
let processed = 0;
let totalChunks = 0;

function setState(s, label) {
  stateEl.className = "state " + s;
  stateEl.textContent = label;
  bar.classList.remove("done", "err");
  if (s === "completed") bar.classList.add("done");
  if (s === "error") bar.classList.add("err");
}

function fmtBytes(n) {
  if (n < 1024) return n + " B";
  if (n < 1024 * 1024) return (n / 1024).toFixed(1) + " KB";
  return (n / (1024 * 1024)).toFixed(1) + " MB";
}

function pickFile() {
  fileInput.click();
}

function loadAudioMeta(file) {
  return new Promise((resolve) => {
    const url = URL.createObjectURL(file);
    const a = new Audio();
    a.preload = "metadata";
    a.src = url;
    a.onloadedmetadata = () => {
      const d = a.duration;
      URL.revokeObjectURL(url);
      resolve(Number.isFinite(d) ? d : 0);
    };
    a.onerror = () => {
      URL.revokeObjectURL(url);
      resolve(0);
    };
  });
}

dropzone.addEventListener("click", (e) => {
  if (e.target.id === "pick") {
    pickFile();
    return;
  }
  if (e.target === dropzone || e.target.tagName === "P") pickFile();
});

$("pick").addEventListener("click", (e) => {
  e.stopPropagation();
  pickFile();
});

["dragenter", "dragover"].forEach((ev) =>
  dropzone.addEventListener(ev, (e) => {
    e.preventDefault();
    dropzone.classList.add("drag");
  })
);
["dragleave", "drop"].forEach((ev) =>
  dropzone.addEventListener(ev, (e) => {
    e.preventDefault();
    dropzone.classList.remove("drag");
  })
);

dropzone.addEventListener("drop", (e) => {
  const f = e.dataTransfer.files[0];
  if (f) handleFile(f);
});

fileInput.addEventListener("change", () => {
  const f = fileInput.files[0];
  if (f) handleFile(f);
});

async function handleFile(file) {
  fullText = "";
  out.innerHTML = "";
  refined.textContent = "";
  copyBtn.disabled = true;
  downloadBtn.disabled = true;
  refineBtn.disabled = true;
  processed = 0;
  totalChunks = 0;
  bar.style.width = "0%";
  stats.textContent = "";

  const dur = await loadAudioMeta(file);
  meta.textContent = `${file.name} · ${fmtBytes(file.size)}${
    dur ? " · " + Math.round(dur) + " sn" : ""
  }`;

  setState("uploading", "Yükleniyor…");
  const fd = new FormData();
  fd.append("file", file);
  fd.append("language", "tr");

  let jobId;
  try {
    const res = await fetch(`${API}/upload`, { method: "POST", body: fd });
    if (!res.ok) throw new Error(await res.text());
    const j = await res.json();
    jobId = j.jobId;
  } catch (e) {
    setState("error", "Yükleme başarısız");
    stats.textContent = String(e.message || e);
    return;
  }

  setState("processing", "İşleniyor…");
  connectStream(jobId);
}

function connectStream(jobId) {
  if (es) {
    es.close();
    es = null;
  }
  fullText = "";
  out.innerHTML = "";

  es = new EventSource(`${API}/stream/${jobId}`);

  es.onmessage = (ev) => {
    let data;
    try {
      data = JSON.parse(ev.data);
    } catch {
      return;
    }
    const st = data.status;
    if (st === "queued") {
      setState("processing", "Hazırlanıyor…");
      totalChunks = data.totalChunks || totalChunks;
      stats.textContent =
        (data.message || "Ses parçalanıyor ve kuyruğa ekleniyor.") +
        (totalChunks ? ` (${totalChunks} parça)` : "");
      return;
    }
    if (st === "sync") {
      fullText = data.text || "";
      out.innerHTML = "";
      if (fullText) {
        const d = document.createElement("div");
        d.className = "chunk";
        d.textContent = fullText;
        out.appendChild(d);
        out.scrollTop = out.scrollHeight;
      }
      return;
    }
    if (st === "error") {
      setState("error", "Hata");
      stats.textContent = data.message || "İşlem hatası";
      bar.style.width = "100%";
      bar.classList.add("err");
      es.close();
      return;
    }
    if (st === "partial" || st === "completed") {
      totalChunks = data.totalChunks || totalChunks;
      if (processed === 0) {
        t0 = performance.now();
      }
      const delta = data.text || "";
      if (delta) {
        fullText += delta;
        const d = document.createElement("div");
        d.className = "chunk";
        d.textContent = delta;
        out.appendChild(d);
        out.scrollTop = out.scrollHeight;
      }
      processed = (data.chunkIndex ?? 0) + 1;
      const pct =
        totalChunks > 0 ? Math.min(100, Math.round((processed / totalChunks) * 100)) : 0;
      bar.style.width = pct + "%";
      const elapsed = (performance.now() - t0) / 1000;
      const per = processed > 0 ? elapsed / processed : 0;
      const left = totalChunks > processed ? (totalChunks - processed) * per : 0;
      stats.textContent =
        totalChunks > 0
          ? `${processed} / ${totalChunks} parça · %${pct} · ~${Math.max(
              0,
              Math.round(left)
            )} sn kaldı`
          : "";

      if (st === "completed") {
        setState("completed", "Tamamlandı");
        bar.style.width = "100%";
        copyBtn.disabled = false;
        downloadBtn.disabled = false;
        refineBtn.disabled = false;
        es.close();
      }
    }
  };

  es.onerror = () => {
    es.close();
    if (!fullText && stateEl.classList.contains("processing")) {
      setState("error", "Bağlantı koptu; yeniden deneyin");
    }
  };
}

copyBtn.addEventListener("click", async () => {
  try {
    await navigator.clipboard.writeText(fullText);
    copyBtn.textContent = "Kopyalandı";
    setTimeout(() => (copyBtn.textContent = "Kopyala"), 1500);
  } catch {
    copyBtn.textContent = "Kopyalanamadı";
  }
});

downloadBtn.addEventListener("click", () => {
  const blob = new Blob([fullText], { type: "text/plain;charset=utf-8" });
  const a = document.createElement("a");
  a.href = URL.createObjectURL(blob);
  a.download = "transkript.txt";
  a.click();
  URL.revokeObjectURL(a.href);
});

async function runRefine() {
  const mode = document.querySelector('input[name="mode"]:checked').value;
  refined.textContent = "";
  refineBtn.disabled = true;
  const res = await fetch(`${API}/refine`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ text: fullText, mode }),
  });
  if (!res.ok || !res.body) {
    refined.textContent = "Düzeltme başlatılamadı.";
    refineBtn.disabled = false;
    return;
  }
  const reader = res.body.getReader();
  const dec = new TextDecoder();
  let buf = "";
  for (;;) {
    const { value, done } = await reader.read();
    if (done) break;
    buf += dec.decode(value, { stream: true });
    const parts = buf.split("\n\n");
    buf = parts.pop() || "";
    for (const block of parts) {
      const line = block.split("\n").find((l) => l.startsWith("data: "));
      if (!line) continue;
      try {
        const j = JSON.parse(line.slice(6));
        if (j.text) {
          const p = document.createElement("div");
          p.className = "chunk";
          p.textContent = j.text;
          refined.appendChild(p);
          refined.scrollTop = refined.scrollHeight;
        }
        if (j.status === "error") {
          refined.appendChild(
            Object.assign(document.createElement("p"), {
              textContent: j.message || "Hata",
              style: "color:var(--err)",
            })
          );
        }
      } catch {
        /* ignore */
      }
    }
  }
  refineBtn.disabled = false;
}

refineBtn.addEventListener("click", runRefine);
