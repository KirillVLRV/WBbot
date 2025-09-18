# WB Slot Bot

Телеграм-бот для мониторинга свободных слотов (приёмки) на Wildberries.

## Быстрый старт (локально)

```bash
python -m venv .venv
source .venv/bin/activate  # Windows: .venv\Scripts\activate
pip install -r requirements.txt

cp .env.example .env  # и заполнить токены
python wb_bot_v22.py
```

## Переменные окружения

- `BOT_TOKEN` — токен Telegram-бота
- `WB_TOKEN` — API-ключ Wildberries (Supplies API)
- `LOG_LEVEL` — уровень логирования (по умолчанию `INFO`)
- `POLL_INTERVAL_SEC` — интервал опроса API (секунды)

## Команды бота (кратко)

- `/start`, `/status`
- `/warehouses`
- `/sub <id>`, `/unsub <id>`, `/list`
- `/free_only on|off`
- `/monitor_on`, `/monitor_off`

## GitHub: первая публикация

```bash
git init
git add .
git commit -m "Initial commit: WB Slot Bot"
git branch -M main
git remote add origin https://github.com/<your-username>/<your-repo>.git
git push -u origin main
```

## Codespaces / Dev Containers

Репозиторий содержит конфиг `.devcontainer/` — откройте репозиторий в GitHub Codespaces и получите сразу готовую среду с Python и зависимостями.

## Лицензия

MIT