import datetime
import json

from dataflows import (
    Flow,
    load,
    dump_to_path,
    PackageWrapper,
    ResourceWrapper,
    printer,
    unpivot,
)


# Page metadata (title, description, chart) kept here because dump_to_path rewrites datapackage.json.
TITLE = "London Economic Output per Head (GVA) by Area"
DESCRIPTION = "Camden and the City of London produced about £264,000 of output per resident in 2014, more than ten times the UK average of £25,000. Gross value added per head for London's areas and the UK's regions, 1997 to 2014, from the London Datastore."
VIEWS = json.loads(r"""[
  {
    "name": "gva-per-head-london-areas-2014",
    "title": "Camden and the City produce over ten times the UK's output per head",
    "description": "Gross value added per head of resident population, 2014, for London's 21 local areas (some combine boroughs). Dashed line: UK average.",
    "resources": [
      "gva"
    ],
    "specType": "vega-lite",
    "spec": {
      "width": "container",
      "height": 520,
      "layer": [
        {
          "transform": [
            {
              "filter": "datum['NUTS level'] == 'NUTS3' && datum.Year == '01-01-2014'"
            },
            {
              "calculate": "toNumber(datum.Value)/1000",
              "as": "gva_k"
            }
          ],
          "mark": {
            "type": "bar",
            "color": "#111827"
          },
          "encoding": {
            "y": {
              "field": "Region name",
              "type": "nominal",
              "sort": "-x",
              "axis": {
                "title": null,
                "labelLimit": 260
              }
            },
            "x": {
              "field": "gva_k",
              "type": "quantitative",
              "axis": {
                "title": "GVA per head, 2014 (£ thousands)"
              }
            },
            "tooltip": [
              {
                "field": "Region name",
                "type": "nominal",
                "title": "Area"
              },
              {
                "field": "gva_k",
                "type": "quantitative",
                "format": ",.1f",
                "title": "GVA per head (£ thousands)"
              }
            ]
          }
        },
        {
          "data": {
            "values": [
              {
                "uk": 24.958,
                "label": "UK average: £25,000"
              }
            ]
          },
          "mark": {
            "type": "rule",
            "color": "#8b929d",
            "strokeDash": [
              4,
              4
            ]
          },
          "encoding": {
            "x": {
              "field": "uk",
              "type": "quantitative"
            }
          }
        },
        {
          "data": {
            "values": [
              {
                "uk": 24.958,
                "label": "UK average: £25,000"
              }
            ]
          },
          "mark": {
            "type": "text",
            "align": "left",
            "dx": 6,
            "dy": -8,
            "color": "#555",
            "fontSize": 11
          },
          "encoding": {
            "x": {
              "field": "uk",
              "type": "quantitative"
            },
            "y": {
              "value": 0
            },
            "text": {
              "field": "label"
            }
          }
        }
      ]
    }
  }
]""")


def set_format_and_name(package: PackageWrapper):
    package.pkg.descriptor["title"] = TITLE
    package.pkg.descriptor["description"] = DESCRIPTION
    package.pkg.descriptor["views"] = VIEWS
    package.pkg.descriptor["name"] = "gva"
    # Change path and name for the resource:
    package.pkg.descriptor["resources"][0]["path"] = "data/gva.csv"
    package.pkg.descriptor["resources"][0]["name"] = "gva"

    yield package.pkg
    res_iter = iter(package)
    first: ResourceWrapper = next(res_iter)
    yield first.it
    yield from package


def filter_gva(rows):
    for row in rows:
        if row["NUTS code"] != "":
            yield row


def remove_duplicates(rows):
    seen = set()
    for row in rows:
        line = "".join("{}{}".format(key, val) for key, val in row.items())
        if line in seen:
            continue
        seen.add(line)
        yield row


unpivoting_fields = [
    {"name": "([0-9]{4})([0-9]{0,1})", "keys": {"Year": "01-01-" r"\1"}}
]

extra_keys = [{"name": "Year", "type": "any"}]
extra_value = {"name": "Value", "type": "any"}


def london_gva(link):
    Flow(
        load(link, sheet=3),
        filter_gva,
        unpivot(unpivoting_fields, extra_keys, extra_value),
        remove_duplicates,
        set_format_and_name,
        dump_to_path(),
        printer(num_rows=1),
    ).process()


london_gva(
    "https://data.london.gov.uk/download/gross-value-added-and-gross-disposable-household-income/922c4abe-d75e-4c58-b6ed-9dace9f933a3/GVA-GDHI-nuts3-regions-uk.xls"
)
