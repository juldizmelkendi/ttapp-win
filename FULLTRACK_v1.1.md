# v1.1 — Полная версия трека (гибрид Android + Windows)

## Сценарий
Ссылка TikTok → распознавание (Shazam/AudD) → поиск ПОЛНОЙ песни на Zaycev / Musify / Hitmo
→ скачивание → файл на ПК/флешке для офлайн-прослушивания в машине.

## Роли (гибрид)
- **Телефон**: после распознавания, если ПК онлайн (`peerOnline`) — ставит задаче
  `fullTrackStatus = "pending"` (ПК подхватит). Если ПК офлайн — ищет и качает сам,
  сохраняет в SAF-папку. При следующей синхронизации автоматически отправляет на ПК
  до 2 готовых MP3, которых у ПК ещё нет (`POST /api/v1/blobs`).
- **ПК**: подхватывает `pending` сразу после `queue/sync` и каждые 120 с; ищет/качает
  в папку сохранения (или `~/.tiktok_mp3_bot_native/full`), регистрирует SHA-256 в
  `saved_hashes` — телефон может забрать файл через существующий `GET /api/v1/blobs/{sha}`.
  Зависшие `searching` (>10 мин) повторяются.

## Контракт (camelCase, все поля с default — обратная совместимость)
QueueItem += `officialDurationSec`, `fullTrackStatus` (""|pending|searching|done|failed|not_found),
`fullTrackSource`, `fullTrackSha256`, `fullTrackPath` (device-local, сохраняется при merge),
`fullTrackDurationSec`, `fullTrackNote`. Windows также догнал паритет: `downloadedAtMs`, `fileUri`.
Config += `findFullTrack` (default true) — ходит и в SafeSyncConfig.

## Новый эндпоинт (Windows)
`POST /api/v1/blobs` — заголовки `X-Sync-Token`, `X-Blob-Sha256`, `X-Blob-Name`;
тело — сырые байты MP3 (лимит 64 МБ). Сервер сверяет SHA-256, кладёт файл в папку
сохранения, регистрирует хэш и обновляет записи очереди с этим `fullTrackSha256`.

## Провайдеры
1. **Zaycev** — проверен end-to-end без логина:
   `GET /api/external/pages/search/tracks?q=&page=1&limit=12` → `trackIds`+`tracksInfo`
   → `POST /api/external/track/filezmeta {trackIds,subscription:false}` → download-hash
   → `GET /api/external/track/download/{hash}` → CDN-ссылка (302 → audio/mpeg).
2. **Musify / Hitmo** — best-effort HTML-парсинг (с датацентровых IP антибот отдаёт 403;
   с домашних/мобильных IP обычно работает). При сбое — тихий переход к следующему источнику.

## Верификация кандидата
Совпадение artist/title (нормализация), фильтр ремиксов/рингтонов/каверов,
сверка длительности с эталоном iTunes (±6 с), приоритет по битрейту,
проверка MP3-заголовка (ID3/0xFF) и размера (100 КБ…60 МБ) после скачивания.

## Версии
Android 1.1.0 (versionCode 2), Windows 1.1.0. Теги: `v1.1.0` в обоих репозиториях.
Включает фикс компиляции Android (`http` → `client` в fetchOfficialDurationSec).

## Проверка на живых устройствах
1. Android: включить «Полная версия трека» в Продвинутом; кинуть ссылку TikTok при
   выключенном ПК → в очереди бейдж Full✓, файл в выбранной папке.
2. ПК онлайн: кинуть ссылку с телефона → Full… → на ПК Full ✓, файл в папке ПК.
3. Синхронизация: телефон качал сам → Sync → MP3 уходит на ПК (лог «принят MP3»).
4. Musify/Hitmo: проверить с домашнего IP; при 403 в логе — источник пропускается.
