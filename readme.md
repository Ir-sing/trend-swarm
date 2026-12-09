# 🐝 trend-swarm

> **Автономный рой ИИ-агентов для непрерывного анализа и выявления трендов.**

[![Python](https://img.shields.io/badge/Python-3.11+-blue?logo=python&logoColor=white)](https://www.python.org/)
[![FastAPI](https://img.shields.io/badge/FastAPI-0.115+-009688?logo=fastapi&logoColor=white)](https://fastapi.tiangolo.com/)
[![Docker](https://img.shields.io/badge/Docker-Enabled-2496ED?logo=docker&logoColor=white)](https://www.docker.com/)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)

**trend-swarm** — это масштабируемый бэкенд на Python, который разворачивает команду автономных агентов (`AutonomousScout`) для мониторинга источников данных, семантического анализа контента и построения математических моделей трендов. Система использует динамическую маршрутизацию LLM (`DynamicModelRouter`) и векторную базу данных для накопления "памяти" и обмена сигналами между агентами через общую доску (`SwarmBlackboard`).

---

## ✨ Ключевые особенности

**🤖 Автономные агенты (Scouts):** Непрерывный цикл сбора данных, управляемый состоянием `SwarmController`.

**🧠 Динамическая маршрутизация LLM:** Гибкий выбор моделей через `litellm` для баланса между стоимостью и качеством анализа.

**📊 Математический движок трендов:** Встроенный `TrendMathEngine` для расчета метрик и выявления значимых паттернов.

**🔗 Семантическая память:** Использование `pgvector` для хранения и поиска эмбеддингов, что позволяет агенту "помнить" контекст.

**🔄 Общая доска сигналов (Blackboard):** Агенты координируют действия через базу данных, обмениваясь приоритетными задачами и результатами кросс-проверки.

**📡 Гибкие коннекторы:** `ResourceConnectorEngine` для подключения различных источников данных (RSS, веб-страницы и др.).

**🐳 Готов к развертыванию:** Полностью контейнеризирован (Dockerfile) и поставляется с `docker-compose` для быстрого старта.

---

## 🏗️ Архитектура и стек

Проект построен на асинхронном Python-стеке:

- **Веб-фреймворк:** FastAPI + Uvicorn
- **База данных:** PostgreSQL 16 с расширением `pgvector`
- **ORM:** SQLAlchemy 2.0 (async)
- **LLM-интеграция:** LiteLLM
- **Парсинг:** BeautifulSoup4, Feedparser, HTTPX
- **Валидация:** Pydantic v2

### Как это работает (кратко)

1.  **Запуск:** `SwarmController` инициализирует пул агентов `AutonomousScout`.
2.  **Патрулирование:** Агент ищет активные сигналы на `SwarmBlackboard`. Если сигналов нет, он переходит в режим патрулирования ресурсов (`patrol_resources`).
3.  **Анализ:** При обнаружении цели агент захватывает ресурс, извлекает данные через коннекторы, прогоняет их через `TrendMathEngine` и LLM.
4.  **Координация:** Результаты записываются в телеметрию (`AgentTelemetry`) и в семантическую память (`TrendMemory`), после чего сигнал на доске помечается как обработанный.

---

## Быстрый старт с Docker Compose

Разверните проект из ZIP или клонируйте репозиторий.

```sh
git clone https://github.com/Ir-sing/trend-swarm.git
cd trend-swarm
```

Создайте файл `.env` рядом с `docker-compose.yml`. Задайте разные случайные значения для `SWARM_ADMIN_TOKEN` и `SWARM_HERMES_TOKEN`. Для генерации каждого значения можно использовать `python -c "import secrets; print(secrets.token_urlsafe(32))"`.

Подключите Ollama с моделями `qwen2.5:3b` и `bge-m3`. На сервере Ollama выполните:

```sh
ollama pull qwen2.5:3b
ollama pull bge-m3
```

Модельный сервер должен принимать соединения от контейнера «Улья». Адрес по умолчанию — `http://host.docker.internal:11434`. Для другого сервера укажите `LOCAL_LLM_URL` в `.env`. При использовании прокси включите адрес Ollama во внутренней сети в `NO_PROXY` контейнера приложения. Поставщика, модели и промпты можно настроить со страницы «Настройки».

```sh
docker compose build
docker compose up -d --pull never --wait
```

Откройте ленту по адресу `http://127.0.0.1:8000`. Для входа в настройки используйте имя `admin` и пароль `SWARM_ADMIN_TOKEN`. Гермес передаёт `SWARM_HERMES_TOKEN` в заголовке `Authorization: Bearer`. PostgreSQL доступен контейнерам по внутренней сети. Команда `docker compose down` остановит сервисы и сохранит том базы.

Подробности проверки и обновления действующей установки приведены в [ACCEPTANCE.md](ACCEPTANCE.md).

---

## 💻 Локальная разработка (без Docker)

Если вы хотите запустить проект напрямую для отладки:

1.  Убедитесь, что у вас установлен **Python 3.11+** и запущен **PostgreSQL** с расширением `pgvector`.
2.  Создайте виртуальное окружение и установите зависимости:

    ```bash
    python -m venv venv
    source venv/bin/activate  # Windows: venv\Scripts\activate
    pip install -r requirements.txt
    ```

3.  Задайте `DATABASE_URL` для локального PostgreSQL в формате `postgresql+asyncpg://user:password@localhost:5432/dbname`.
4.  Запустите приложение:

    ```bash
    uvicorn app.main:app --host 0.0.0.0 --port 8000 --reload
    ```

---

## 📂 Структура проекта (основное)

```text
trend-swarm/
├── app/
│   ├── main.py              # Точка входа FastAPI
│   ├── swarm_worker.py      # Ядро: AutonomousScout, логика роя
│   ├── database.py          # Асинхронное подключение к БД (AsyncSessionLocal)
│   ├── models.py            # Модели SQLAlchemy (Resource, TrendMemory и др.)
│   ├── connectors.py        # ResourceConnectorEngine
│   ├── llm_router.py        # DynamicModelRouter
│   └── math_engine.py       # TrendMathEngine
├── .github/workflows/       # CI/CD (docker-publish.yml)
├── Dockerfile
├── docker-compose.yml
├── requirements.txt
└── .env                     # (создается локально, не коммитится)
```

---

## ⚙️ Конфигурация

Основные параметры задаются через переменные окружения (в файле `.env` или в `docker-compose.yml`):

| Переменная | Описание | Пример |
| :--- | :--- | :--- |
| `DATABASE_URL` | Строка подключения к PostgreSQL (async). | `postgresql+asyncpg://user:pass@db:5432/trend_swarm` |
| `*_API_KEY` | Ключи для провайдеров LLM, используемых в `litellm`. | `OPENAI_API_KEY=sk-...` |

---

## 🤝 Вклад в проект

Проект находится в активной разработке. Если вы хотите предложить улучшения или сообщить об ошибке, создавайте Issue или отправляйте Pull Request.

1.  Форкните репозиторий.
2.  Создайте ветку для вашей фичи (`git checkout -b feature/amazing-feature`).
3.  Закоммитьте изменения (`git commit -m 'Add some amazing feature'`).
4.  Запушьте ветку (`git push origin feature/amazing-feature`).
5.  Откройте Pull Request.

---
