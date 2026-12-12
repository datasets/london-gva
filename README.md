<a className="gh-badge" href="https://datahub.io/core/london-gva"><img src="https://badgen.net/badge/icon/View%20on%20datahub.io/orange?icon=https://datahub.io/datahub-cube-badge-icon.svg&label&scale=1.25" alt="badge" /></a>

Camden and the City of London produced about £264,000 of output per resident in 2014, more than ten times the UK average of £25,000. Gross value added per head for London's areas and the UK's regions, 1997 to 2014, from the London Datastore.

This is a frozen snapshot and is no longer updated: the London Datastore source file (NUTS3 GVA per head to 2014) has not been revised since 2015.

### Data
One file, `data/gva.csv`: gross value added (GVA) per head in pounds for the UK, England, the UK's regions, London's five sub-regions and its 21 local areas (NUTS3; some combine boroughs), 1997 to 2014.

### Preparation

You will need Python 3.6 or greater and dataflows library to run the script

To update the data run the process script locally:

```


# Install dataflows
pip install dataflows

# Run the script
python london-gva.py
```

### License

Open Government Licence


> You are encouraged to use and re-use the Information that is available under this licence freely and flexibly, with only a few conditions.
Using Information under this licence
>Use of copyright and database right material expressly made available under this licence (the 'Information') indicates your acceptance of the terms and conditions below.
> The Licensor grants you a worldwide, royalty-free, perpetual, non-exclusive licence to use the Information subject to the conditions below.
> This licence does not affect your freedom under fair dealing or fair use or any other copyright or database right exceptions and limitations.

You may find further information [here](http://www.nationalarchives.gov.uk/doc/open-government-licence/version/3/)
