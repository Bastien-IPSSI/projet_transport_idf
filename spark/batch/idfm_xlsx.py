"""Lecture des feuilles de validations journalières des classeurs IDFM."""

import re
from datetime import date, timedelta
from io import BytesIO
from xml.etree import ElementTree as ET
from zipfile import ZipFile


COLUMNS = (
    "jour",
    "categorie_titre",
    "nb_vald",
    "id_refa_lda",
    "id_zdc",
    "libelle_arret",
    "id_groupoflines",
)
DAILY_COLUMNS = {"jour", "categorie_titre", "nb_vald"}
COLUMN_ALIASES = {"date": "jour", "id_groupofligne": "id_groupoflines"}
SHEET = re.compile(r"xl/worksheets/sheet\d+\.xml")
NS = "{http://schemas.openxmlformats.org/spreadsheetml/2006/main}"


def sheet_rows(source):
    for event, element in ET.iterparse(source, events=("start", "end")):
        if element.tag == NS + "sheetData":
            if event == "end":
                break
            sheet_data = element
        elif event == "end" and element.tag == NS + "row":
            yield element
            # Retire chaque ligne de l'arbre pour garder une mémoire stable.
            sheet_data.remove(element)


def cell_value(cell, strings):
    kind = cell.get("t", "n")
    if kind == "inlineStr":
        return "".join(node.text or "" for node in cell.iter(NS + "t"))

    value = cell.findtext(NS + "v")
    if not value or kind in ("b", "e"):
        return None
    if kind == "s":
        return strings[int(value)]
    return value


def excel_day(cell, value, epoch):
    kind = cell.get("t", "n")
    if kind == "d":
        return value.split("T", 1)[0]
    if kind == "n":
        try:
            return (epoch + timedelta(days=int(float(value)))).isoformat()
        except (ValueError, OverflowError):
            return None
    return value


def read_workbook(path, content):
    """Produit les champs utiles au batch, une ligne à la fois sur un exécuteur."""
    with ZipFile(BytesIO(content)) as workbook:
        strings = []
        if "xl/sharedStrings.xml" in workbook.namelist():
            entries = ET.fromstring(workbook.read("xl/sharedStrings.xml"))
            strings = ["".join(node.text or "" for node in item.iter(NS + "t")) for item in entries]

        properties = ET.fromstring(workbook.read("xl/workbook.xml")).find(NS + "workbookPr")
        uses_1904 = properties is not None and properties.get("date1904") in ("1", "true")
        epoch = date(1904, 1, 1) if uses_1904 else date(1899, 12, 30)

        found_daily_sheet = False
        for name in workbook.namelist():
            if not SHEET.fullmatch(name):
                continue

            with workbook.open(name) as source:
                rows = sheet_rows(source)
                header = next(rows, ())
                positions = {}
                for cell in header:
                    label = (cell_value(cell, strings) or "").strip().lower()
                    column = COLUMN_ALIASES.get(label, label)
                    if column in COLUMNS:
                        positions[cell.attrib["r"].rstrip("0123456789")] = column

                if not DAILY_COLUMNS.issubset(positions.values()):
                    continue

                found_daily_sheet = True
                for row in rows:
                    values = {}
                    for cell in row:
                        column = positions.get(cell.attrib["r"].rstrip("0123456789"))
                        if column is None:
                            continue

                        value = cell_value(cell, strings)
                        if column == "jour" and value is not None:
                            value = excel_day(cell, value, epoch)
                        values[column] = value

                    if any(value is not None for value in values.values()):
                        yield tuple(values.get(column) for column in COLUMNS)

        if not found_daily_sheet:
            raise ValueError(f"Aucune feuille de validations journalières trouvée dans {path}")
