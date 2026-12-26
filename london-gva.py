"""Rebuild data/gdp-per-head.csv from the Office for National Statistics (standard library only).

Takes table 7 (GDP per head at current market prices) of the newest regional GDP edition: the UK, England,
the UK's nations and regions, and London's sub-regions and local areas.
data/gva.csv is the 2015 edition of an older measure, 1997 to 2014, and is not touched.
"""
import csv
import io
import json
import re
import time
import urllib.parse
import urllib.request
import zipfile
from pathlib import Path
from xml.etree import ElementTree

ONS = "https://www.ons.gov.uk"
DATASET = "/economy/grossdomesticproductgdp/datasets/regionalgrossdomesticproductallnutslevelregions"
UA = "datahub-commons-refresh/1.0 (+https://github.com/datasets; hello@datahub.io)"
OUT = Path(__file__).resolve().parent / "data" / "gdp-per-head.csv"
NS = {"m": "http://schemas.openxmlformats.org/spreadsheetml/2006/main"}
REL = "{http://schemas.openxmlformats.org/officeDocument/2006/relationships}id"


def get(url):
    time.sleep(3)  # ONS limits the rate of requests
    request = urllib.request.Request(url, headers={"User-Agent": UA})
    with urllib.request.urlopen(request, timeout=90) as response:
        return response.read()


def workbook(edition):
    name = json.loads(get(f"{ONS}{edition}/data"))["downloads"][0]["file"]
    return zipfile.ZipFile(io.BytesIO(get(f"{ONS}/file?uri={urllib.parse.quote(edition)}/{name}")))


def sheet(book, title):
    """Yield each row of a worksheet as {column letters: text}."""
    strings = ["".join(t.text or "" for t in si.iter("{%s}t" % NS["m"]))
               for si in ElementTree.fromstring(book.read("xl/sharedStrings.xml"))]
    links = {r.get("Id"): r.get("Target") for r in ElementTree.fromstring(book.read("xl/_rels/workbook.xml.rels"))}
    names = {s.get("name").strip(): links[s.get(REL)]
             for s in ElementTree.fromstring(book.read("xl/workbook.xml")).iterfind(".//m:sheet", NS)}
    path = names[title].lstrip("/")
    root = ElementTree.fromstring(book.read(path if path.startswith("xl/") else "xl/" + path))
    for row in root.iterfind(".//m:row", NS):
        cells = {}
        for c in row.iterfind("m:c", NS):
            v = c.find("m:v", NS)
            if v is not None:
                cells[re.match("[A-Z]+", c.get("r")).group()] = strings[int(v.text)] if c.get("t") == "s" else v.text
        yield cells


def main():
    editions = [d["uri"] for d in json.loads(get(f"{ONS}{DATASET}/data"))["datasets"]]
    newest = max((e for e in editions if re.search(r"/1998to20\d\d$", e)), key=lambda e: e[-4:])
    years, rows = None, []
    for row in sheet(workbook(newest), "Table 7"):
        code = (row.get("B") or "").strip()
        if code == "ITL code":
            years = {col: int(text) for col, text in row.items() if re.fullmatch(r"\d{4}", text)}
        elif code in ("UK", "TLB") or re.fullmatch(r"TL[C-N]", code) or re.fullmatch(r"TLI\d+", code):
            rows += [[row["A"].strip(), code, row["C"].strip(), year, int(float(row[col]))] for col, year in years.items()]
    areas = {r[1] for r in rows}
    last = max(years.values())
    assert sorted(years.values()) == list(range(1998, last + 1)) and last >= 2024, years
    assert len(areas) >= 40 and len(rows) == len(areas) * len(years), (len(areas), len(rows))
    with OUT.open("w", newline="") as f:
        writer = csv.writer(f, lineterminator="\n")
        writer.writerow(["ITL level", "ITL code", "Region name", "Year", "GDP per head"])
        writer.writerows(rows)
    print(f"{len(areas)} areas, 1998 to {last}, {len(rows)} rows from {newest}")


if __name__ == "__main__":
    main()
