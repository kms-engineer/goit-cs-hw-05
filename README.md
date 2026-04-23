# goit-cs-hw-05

Домашнє завдання до модуля "Асинхронна обробка".

## Структура

- `task1/` — асинхронне сортування файлів за розширенням.
- `task2/` — аналіз частоти слів через MapReduce та побудова графіка.

## Підготовка середовища

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

## Запуск Task 1

```bash
python3 task1/main.py /шлях/до/source /шлях/до/output
```

## Запуск Task 2

```bash
python3 task2/main.py https://www.gutenberg.org/cache/epub/1513/pg1513.txt
```

Графік буде збережено у `task2/top_words.png`, якщо не передати інший шлях через `--output`.
