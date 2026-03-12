from pathlib import Path

SQL_TEXT = (Path(__file__).with_name("bootstrap.sql")).read_text(encoding="utf-8")
