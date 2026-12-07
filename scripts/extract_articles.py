"""Write the plain English text of selected SCEAI articles to text files.

Usage: python scripts/extract_articles.py <Articles.csv> <out_dir> <id_prefix> [<id_prefix> ...]
Each id_prefix is the first 8 hex characters of an article Id (the suffix of its S3 folder).
"""
import csv
import html
import re
import sys
from pathlib import Path


def plain(text: str) -> str:
    text = re.sub(r"(?i)<br\s*/?>|</p>|</li>|</h\d>", "\n", text or "")
    text = re.sub(r"<[^>]+>", "", text)
    text = html.unescape(text)
    return re.sub(r"\n\s*\n+", "\n\n", text).strip()


def main() -> None:
    src, out, *prefixes = sys.argv[1:]
    want = {p.lower() for p in prefixes}
    csv.field_size_limit(sys.maxsize if sys.maxsize < 2**31 else 2**31 - 1)
    Path(out).mkdir(parents=True, exist_ok=True)
    found = set()
    with open(src, encoding="utf-8-sig", newline="") as f:
        for row in csv.DictReader(f):
            key = row["Id"][:8].lower()
            if key not in want or key in found:
                continue
            found.add(key)
            body = plain(row["ContentEN"])
            Path(out, f"{key}.txt").write_text(f"{row['TitleEN']}\n{row.get('PublishedDate') or row.get('ArticleDate')}\n\n{body}\n", encoding="utf-8")
            print(f"{key}  {len(body):>6} chars  {row['TitleEN']}")
    for p in sorted(want - found):
        print(f"{p}  NOT FOUND")


if __name__ == "__main__":
    main()
