# Лабораторные работы по анализу данных на Python

## ЛР № 1. Контрактные транзакции USAspending

Пять годовых архивов All Agencies / Contracts / Full за FY 2022–FY 2026.
Период включает действия с 1 октября 2021 года по 30 сентября 2026 года.
[Паспорт набора](DATASET.md) содержит определения полей и обоснование типов.

### Окружение

Требуется Python **3.12.14**. Для Windows можно использовать проверенную сборку
[Python Build Standalone](https://github.com/astral-sh/python-build-standalone/releases/tag/20260825),
поскольку [официальный выпуск](https://www.python.org/downloads/release/python-31214/) распространяется в исходниках.
Откройте корень проекта в VS Code и выберите интерпретатор из `.venv` через Python: Select Interpreter.
Расширения курса — Python, Pylance, Jupyter, Ruff и GitLens.

```powershell
$env:POETRY_VIRTUALENVS_IN_PROJECT = "true"
poetry env use C:/path/to/cpython-3.12.14/python.exe
poetry install
. .venv/Scripts/Activate.ps1
python --version
python -c "import sys; print(sys.executable); print(sys.prefix != sys.base_prefix)"
```

`requirements.txt` фиксирует пакеты для отдельной установки через pip в Windows.
`pyproject.toml` описывает прямые зависимости и группу dev, `poetry.lock` закрепляет решения для поддерживаемых платформ.

### Данные и очистка

```powershell
python -m src.download
python -m src.pipeline --export-debug --verify-repeat
```

`data/raw` хранит неизменяемые ZIP. Конвейер пишет проекцию и срез в `data/interim`, итоговый
`clean.parquet` в `data/processed`, сводку и журнал в `logs`. Эти каталоги исключены из Git.

Срез на 200 000 строк строится потоково, по 40 000 из каждого архива. Режим `--mode debug`
ограничивает чтение исходных файлов, а `--stage` останавливает запуск на выбранном этапе.
Параметр `--projected` позволяет повторно использовать промежуточный Parquet.

### Блокноты и замеры

```powershell
python -m src.pipeline --projected data/interim/debug.parquet --output data/processed/clean_debug.parquet --report logs/cleaning_debug.json --verify-repeat
python -m src.verify
python -m src.benchmark
```

- [Первичная разведка](notebooks/01_overview.ipynb) показывает типы, пропуски и статистику по полям.
- [Очистка](notebooks/02_cleaning.ipynb) выполняет те же функции, что и CLI, по отдельным ячейкам.
- [Открыть в Google Colab](https://colab.research.google.com/github/tion-dot/lab/blob/main/notebooks/03_colab.ipynb).
  Блокнот может собрать срез из официальных архивов или принять готовый `data/interim/debug.csv`.
- `src.benchmark` формирует таблицы и диаграммы сериализации, оптимизации схемы и сравнения pandas и Polars.

### Базы данных

Для PostgreSQL создайте отдельную базу и роль с правом создавать схемы. Скопируйте `.env.example`
в `.env` и впишите параметры подключения. Схемы и запросы находятся в [sql](sql).

```powershell
python -m src.db --keep-postgres-schema
```

Команда наполняет SQLite пакетами и сравнивает два способа PostgreSQL: пакетный INSERT и COPY.
В DBeaver откройте `data/processed/contracts.sqlite`, подключите PostgreSQL через реквизиты
в `.env` и выберите схему COPY из `logs/databases.json`. Контрольные запросы подсчитывают
строки, агрегируют обязательства по ведомству и проверяют выборку по диапазону дат до и после индекса.
Для запуска только SQLite добавьте `--sqlite-only`.

[GitHub Actions](https://github.com/tion-dot/lab/actions) может загрузить исходные архивы напрямую
в свою временную среду и выполнить обработку. Исходные ZIP и базы в репозиторий не добавляются.

### Результаты

За FY 2022–FY 2026 прочитаны 34 CSV из пяти ZIP. Все 32 247 544 транзакции прошли этапы
очистки, а блокнот и CLI дали построчное совпадение на срезе из 200 000 строк.
Сводки и диаграммы доступны в артефакте `lab1-audit` на странице запуска.

[Полная очистка](https://github.com/tion-dot/lab/actions/runs/47684554544) ·
[Сравнение СУБД и проверка воспроизводимости](https://github.com/tion-dot/lab/actions/runs/47687767372) ·
[ER-диаграмма](docs/ER.png)
