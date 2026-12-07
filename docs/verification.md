# Проверки и результаты

## Проверка результата демо

После запуска [сценария из README](../README.md#запуск) скопируйте `ticket_id` из ответа `create_ticket`. Дождитесь записи `command_delivered` для этого тикета в логах воркера. Затем откройте Django shell.

```sh
docker compose exec worker python manage.py shell
```

Подставьте ID своей ставки и выполните команды.

```python
from risk.models import OutgoingCommand, Ticket, WalletEntry

ticket = Ticket.objects.select_related("wallet").get(pk="<ticket_id>")
confirmation = OutgoingCommand.objects.get(
    ticket=ticket,
    kind=OutgoingCommand.Kind.CONFIRM,
)

print(ticket.status)  # accepted
print(ticket.wallet.balance_minor)  # 40000 cents ($400.00)
print(WalletEntry.objects.get(ticket=ticket).amount_minor)  # 10000 cents ($100.00)
print(confirmation.status)  # delivered
```

Значения баланса приведены для кошелька на $500.00 с одной ставкой на $100.00.

## Функциональные тесты и миграции

```sh
docker compose run --rm worker python manage.py test
docker compose run --rm worker python manage.py makemigrations --check --dry-run
```

Первый запуск проверяет принятие, отказ, остаток кошелька, блокировки PostgreSQL, откат, позднюю рекомендацию, повторы через WebSocket, проверки безопасности и состояние воркера. Django создаёт отдельную тестовую базу. Можно добавить к `manage.py test` флаг `-v 2`, чтобы увидеть имена отдельных тестов.

Вторая команда проверяет, совпадают ли модели с записанными миграциями. Ожидаемый вывод — `No changes detected`.

## Линтинг и форматирование

Ruff проверяет Python-код, порядок импортов и форматирование. Версия закреплена в [зависимостях для разработки](../requirements-dev.txt).

```sh
python3 -m venv .venv
. .venv/bin/activate
python -m pip install -r requirements-dev.txt
ruff check .
ruff format --check .
```

Для применения автоматических правок запустите `ruff check --fix .` и `ruff format .`.

## Покрытие тестами

```sh
docker compose run --rm -e COVERAGE_FILE=/tmp/risk-coverage worker sh -ec '
  python -m pip install --user -r requirements-dev.txt
  python -m coverage run manage.py test
  python -m coverage combine
  python -m coverage report
'
```

Отчёт учитывает строки и ветвления приложения, эмулятора и дочерних процессов. Код тестов и сгенерированные миграции исключены. Общий порог покрытия — 95%.

| Проверка | Результат чистого прогона |
|---|---:|
| Основной набор | 58 из 58 |
| Покрытие строк | 100% (652 из 652) |
| Покрытие ветвлений | 99,39% (163 из 164) |

Единственная непройденная ветка в этом замере — импорт `manage.py` как модуля.

## Результат нагрузочного прогона

```sh
docker compose run --rm worker python manage.py test risk.tests.load_profile
```

Профиль подаёт 50 тикетов/с в течение 30 секунд и 100 тикетов/с в течение 10 секунд. Один воркер обменивается сообщениями с эмулятором через одну WS-сессию по loopback. Эмулятор возвращает рекомендацию через 200 мс. Лимит ожидания — 64 тикета. PostgreSQL 17.12 работал в отдельном контейнере. Образ использовал Python 3.13.18 и Django 5.2.20. Docker VM на arm64 предоставляла 18 CPU и 7,75 ГиБ памяти.

| Показатель | Результат |
|---|---:|
| Подано тикетов | 2 500 |
| ACK в пределах 2 с от создания тикета | 2 500 |
| Поздние подтверждения | 0 |
| Незавершённые тикеты | 0 |
| Максимальная задержка от создания до записи ACK | 439,1 мс |
| Максимальное отставание подачи от расписания | 13,6 мс |

Замер относится к этому стенду с эмулятором. Диагностика перегрузки описана отдельно. [Эксперимент в дизайн-доке](design.md#диагностика-перегрузки)
