<a className="gh-badge" href="https://datahub.io/core/london-gva"><img src="https://badgen.net/badge/icon/View%20on%20datahub.io/orange?icon=https://datahub.io/datahub-cube-badge-icon.svg&label&scale=1.25" alt="badge" /></a>

Westminster and the City of London produced about £965,000 of output per resident in 2024, 23 times the UK average of £42,000, because so many people who work there live elsewhere. GDP per head for London's areas and the UK's regions, 1998 to 2024, from the Office for National Statistics.

## Data

- `data/gdp-per-head.csv`: GDP per resident in pounds, at the prices of each year, for the UK, England, the UK's nations and regions, and London's five sub-regions and 21 local areas (some combine boroughs), 1998 to 2024. The figures for 2024 are provisional.
- `data/gva.csv`: the older series this dataset began with, gross value added per head from 1997 to 2014, as published in December 2015. It is kept unchanged and **ends in 2014**.

Do not join the two files. GDP adds taxes on products and takes off subsidies, the ONS has since changed its method, and some areas differ: the older file pairs the City of London with Camden, the newer one with Westminster.

Output is counted where people work and divided by the number who live there, so areas with many commuters show very high figures. It is not a measure of residents' income.

## Where the figures come from

- [Office for National Statistics, regional GDP for all ITL regions](https://www.ons.gov.uk/economy/grossdomesticproductgdp/datasets/regionalgrossdomesticproductallnutslevelregions), table 7, published in September 2026.
- [London Datastore spreadsheet of the older ONS figures](https://data.london.gov.uk/download/gross-value-added-and-gross-disposable-household-income/922c4abe-d75e-4c58-b6ed-9dace9f933a3/GVA-GDHI-nuts3-regions-uk.xls), sheet "GVA Per Head".

The newer file was last updated on 26 December 2026. It is not on a timer: `python london-gva.py` (no extra packages needed) fetches the newest ONS edition.

### License

Open Government Licence


> You are encouraged to use and re-use the Information that is available under this licence freely and flexibly, with only a few conditions.
Using Information under this licence
>Use of copyright and database right material expressly made available under this licence (the 'Information') indicates your acceptance of the terms and conditions below.
> The Licensor grants you a worldwide, royalty-free, perpetual, non-exclusive licence to use the Information subject to the conditions below.
> This licence does not affect your freedom under fair dealing or fair use or any other copyright or database right exceptions and limitations.

You may find further information [here](http://www.nationalarchives.gov.uk/doc/open-government-licence/version/3/)
