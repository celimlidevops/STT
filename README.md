# STT — Konuşmayı Metne

Ses dosyasını yükleyip **Speech-to-Text** ile metne çeviren, sonuçları **SSE** ile canlı akıtan ve isteğe bağlı **AI ile metin düzeltme** sunan Docker tabanlı sistem.

## Bileşenler

| Servis | Açıklama |
|--------|----------|
| **frontend** | Nginx + statik HTML/CSS/JS; `/api` isteklerini backend’e iletir. |
| **backend** | FastAPI: dosya yükleme, ffmpeg ile parçalama, RabbitMQ’ya görev, SSE ile sonuç, LLM ile `/refine`. |
| **worker** | `faster-whisper`: `stt.tasks` kuyruğunu dinler, metni `stt.results` kuyruğuna yazar. |
| **rabbitmq** | Görev ve sonuç kuyrukları; yönetim UI: port 15672. |

Akış özeti: yükleme → plan + hemen `jobId` → arka planda WAV parçaları ve kuyruk → worker transkripsiyon → backend sıralı birleştirme + overlap düzeltmesi → SSE.

## Gereksinimler

- Docker ve Docker Compose
- (İsteğe bağlı) Metin düzeltme için OpenAI uyumlu API anahtarı
- (İsteğe bağlı) Hugging Face token — model indirme limiti / hız için

## Hızlı başlangıç

```bash
cd stt
copy .env.example .env
# İsteğe bağlı: OPENAI_API_KEY, HF_TOKEN, WHISPER_MODEL=small
docker compose up -d --build
```

- **Arayüz:** http://localhost:3000  
- **API (doğrudan):** http://localhost:8001 (varsayılan host portu; `.env` ile `BACKEND_HOST_PORT` değiştirilebilir)  
- **RabbitMQ yönetim:** http://localhost:15672 — kullanıcı/şifre: `guest` / `guest`

Çoklu worker:

```bash
docker compose up -d --scale worker=2
```

## Ortam değişkenleri (`.env`)

| Değişken | Açıklama |
|----------|----------|
| `BACKEND_HOST_PORT` | Host’ta backend portu (varsayılan `8001`; 8000 doluysa kullanın). |
| `OPENAI_API_KEY` | AI metin düzeltme (`/refine`) için. Boşsa düzeltme uç noktası hata mesajı döner. |
| `OPENAI_BASE_URL` | Uyumlu API tabanı (varsayılan OpenAI). |
| `REFINE_MODEL` | Düzeltme modeli (örn. `gpt-4o-mini`). |
| `WHISPER_MODEL` | `tiny` … `large` — küçük modeller CPU’da daha hızlı ilk sonuç verir. |
| `WHISPER_DEVICE` | `cpu` veya `cuda` (GPU’lu ortamda). |
| `WHISPER_LANGUAGE` | Varsayılan dil kodu (örn. `tr`). |
| `HF_TOKEN` | Hugging Face erişim token’ı; model indirme için önerilir. |
| `MAX_CHUNK_DURATION` | Parça süresi (saniye). |
| `CHUNK_OVERLAP_SECONDS` | Komşu parçalar arası örtüşme (saniye). |

## API özeti

| Metot | Yol | Açıklama |
|-------|-----|----------|
| `POST` | `/upload` | `multipart/form-data`: `file`, `language` (form). Dönüş: `{ "jobId": "..." }`. |
| `GET` | `/stream/{jobId}` | SSE: `partial` / `completed` / `error`; iş başında `queued` olayı. |
| `POST` | `/refine` | JSON: `{ "text": "...", "mode": "sentence" \| "paragraph" }` — SSE ile parça parça düzeltilmiş metin. |
| `GET` | `/health` | Sağlık kontrolü. |

Tarayıcıdan kullanımda istekler `http://localhost:3000/api/...` üzerinden gider (nginx proxy).

## Desteklenen ses / video

Örnek uzantılar: `.mp3`, `.wav`, `.ogg`, `.m4a`, `.flac`, `.mp4` (içindeki ses). ffmpeg ile işlenir; çok büyük dosyalar için nginx’te gövde boyutu sınırı kaldırılmıştır, backend yükleme akışlı diske yazar.

## Sorun giderme

- **İlk transkripsiyon gecikmesi:** Uzun dosyada önce parçalar kuyruğa eklenir; CPU’da `medium` model ilk parça için dakikalar sürebilir. Daha hızlı denemek için `WHISPER_MODEL=small` veya `base`.
- **HF Hub uyarısı:** `HF_TOKEN` tanımlayın veya yüklemeyi tekrar deneyin.
- **Port çakışması:** `BACKEND_HOST_PORT` ile backend host portunu değiştirin.
- **Worker `requests` / bağımlılık:** `worker/requirements.txt` güncel olmalı; imajı `--no-cache` ile yeniden derleyin.

## Proje yapısı

```
stt/
├── backend/          # FastAPI uygulaması
├── worker/           # faster-whisper tüketicisi
├── frontend/         # nginx + static/
├── docker-compose.yml
├── .env.example
├── NOte.txt          # Ürün / mimari notları
└── README.md
```

Detaylı ürün tanımı ve kabul kriterleri için `NOte.txt` dosyasına bakın.
