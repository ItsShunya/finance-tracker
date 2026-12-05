![finance-tracker](https://socialify.git.ci/ItsShunya/finance-tracker/image?font=Inter&logo=https%3A%2F%2Fbeancount.github.io%2Ffava%2F_static%2Flogo.png&name=1&owner=1&pattern=Plus&theme=Light)

This is the setup I use to keep track of my personal finances: transactions, savings and investments. It has the [Beancount](https://beancount.github.io/) importers for my banks, and [Fava](https://beancount.github.io/fava/) with a couple of custom dashboards to look at everything.

The importers are based on [redstreet's importers](https://github.com/redstreet/beancount_reds_importers). I didn't need most of their features and wanted to customize them, so instead of using them as a dependency I reused the parts I needed.

It uses Beancount v3 and won't work with v1 or v2.

Feel free to fork it. [docs/getting-started.md](docs/getting-started.md) explains how to adapt it to your own banks and ledger.

## Structure

It follows the layout recommended by beangulp: importers, ledger and documents are kept apart. The importers are public, the ledger and documents are private submodules.

- `config.py`: entry point. Sets up one importer per account and runs beangulp.
- `src/`
  - `importers/`: one importer per bank (CaixaBank, Paypal, Revolut, N26, MyInvestor, Payflow), plus one for the payslips.
  - `converters/`: turns the Payflow screenshots into CSV, since the app has no export.
  - `readers/`: generic CSV and OFX readers the importers build on.
  - `transactions/`: turns the parsed rows into Beancount transactions and balances.
  - `util/`: small helpers.
- `ledger/`: the Beancount ledger, split by bank and year.
- `documents/`: the statements downloaded from each bank, one file per month.
- `dashboards/`: the Fava dashboards.

## Setup

You need Python 3.13+. Clone it and install the dependencies with [uv](https://docs.astral.sh/uv/):

```bash
git clone --recurse-submodules https://github.com/ItsShunya/Personal-Finances.git
cd Personal-Finances
uv sync
```

The Payflow converter also needs [tesseract](https://github.com/tesseract-ocr/tesseract) to read the screenshots (`tesseract-ocr` on Debian and Ubuntu).

uv downloads Python 3.13 if you don't have it. If you use Nix, `nix develop` gives you Python, uv, make, git, ssh and tesseract, and makes uv use that Python instead:

```bash
nix develop
uv sync
```

> [!NOTE]
> Both share the same `.venv`, so stick to one of them. A `.venv` made inside `nix develop` won't work outside of it, because packages like numpy need the libraries the Nix shell provides.

## Usage

Everything goes through `make`; run it without arguments to see the targets. At the start of every month:

1. Download last month's statements into `documents/<Bank>/`, named `YYYY-MM-<Bank>.<ext>`, and the payslip into `documents/Paycheck/` (see [Payslips](#payslips)). Payflow has no export, so take screenshots of the month in the app instead (see [Payflow](#payflow)).
2. CaixaBank only exports Norma 43 (CSB43), so convert it to OFX, and turn the Payflow screenshots into CSV:
   ```bash
   make caixabank-ofx IN=~/Downloads/<file>
   make payflow-csv IN="~/Downloads/Screenshot_*.jpg"
   ```
3. Extract the transactions:
   ```bash
   make extract
   ```
   This writes `ledger/<Bank>/<year>/<month>-<bank>.bean` for every bank with a document. Banks with no document, or with a `.bean` already there, are skipped, so it never overwrites a month you've already reviewed. Use `MONTH=YYYY-MM` for another month, or `make extract-<bank>` for a single bank.
4. Review the new files. [smart_importer](https://github.com/beancount/smart_importer) fills in the categories and payees based on the existing ledger, but it gets some wrong. `make format` lines the amounts up like the rest of the ledger. Then include the months in the year's file.
5. Fetch the fund prices since the last run (see [Investments](#investments)):
   ```bash
   make prices
   ```
6. Check the ledger and look at it locally:
   ```bash
   make check
   make fava   # http://localhost:5000
   ```
7. Commit in `ledger/` and `documents/`, bump the submodules here and `make deploy`.

`make identify` is handy when a new file isn't picked up: it shows which importer matches each document.

## Investments

The index funds I hold at MyInvestor are commodities named by their ISIN, bought into `Assets:EU:MyInvestor:Funds` at cost. Each one has a `price` source in `ledger/accounts.bean` pointing at the fund's Yahoo ticker, which you can find by searching the ISIN on Yahoo Finance:

```beancount
2026-11-01 commodity IE00BYX5NX33
  name: "Fidelity MSCI World"
  price: "EUR:yahoo/0P0001CLDK.F"
```

`make prices` runs [bean-price](https://github.com/beancount/beanprice) and appends one price per weekday since the last one to `ledger/prices.bean`. Fava and the dashboards use them to value the funds, so the gains show up without logging anything by hand. MyInvestor doesn't export a price history, which is why the prices come from Yahoo.

To add a fund, add its commodity like the one above and its name, as it appears in the MyInvestor export, to `funds` in `config.py`.

## Payflow

Payflow is the flexible pay card I use for meals and public transport. What I spend with it comes out of the next month's gross salary, so it never shows up in the bank. The app can't export anything, so `src/converters/payflow.py` reads screenshots of it with tesseract and writes a CSV per month. The CSVs are what goes in `documents/`, the screenshots can be thrown away after.

In the app, open *Flexible Benefits Consumption*, filter by month and take screenshots from the monthly summary at the top down to the 1st. They can overlap, and you can do several months in one go as long as the screenshots stay in the order you took them. Then:

```bash
make payflow-csv IN="~/Downloads/Screenshot_*.jpg"
```

writes `documents/Payflow/YYYY-MM-Payflow.csv` for every month in them. It checks each month's payments against the summary and warns if they don't add up, which means a screenshot is missing or something was misread. Have a look at the CSV before importing it: long names come out cut, like in the app.

The importer books each payment on `Liabilities:Payflow` at its full price, not the "Your cost" the app shows, because the tax saving already shows up in the payroll as less IRPF. The CSV keeps "Your cost" and "Saved" anyway. The next month's payslip pays it off.

## Payslips

The payslips (nóminas) go in `documents/Paycheck/`, named `YYYY-MM_<anything>.pdf`, and `make extract` picks them up like the statements. `src/importers/paycheck` reads the usual Spanish layout and books each payslip as one transaction: the gross pay on `Income:Salary`, the IRPF and Social Security withheld as expenses, what was paid in kind (the Payflow card, the health insurance) on its account, and the net pay on `Assets:Zero-Sum-Accounts:Payroll`.

The salary deposit in the bank goes to that same zero-sum account instead of `Income:Salary`, so the two cancel out and the income isn't counted twice. Anything left on it is a payslip or a deposit missing its other half. The importer refuses a payslip whose concepts don't add up to the net pay. Scanned payslips have no text to read, so type those in by hand.

## Dashboards

`dashboards/` has two [fava-dashboards](https://github.com/andreasgerstmayr/fava-dashboards), shown under *Dashboards* in Fava:

- **Overview**: net worth, assets and liabilities over time, the funds' value against what I paid for them and each fund's gain, income vs. expenses, monthly P&L, savings rate and expenses by category.
- **Monthly**: where the money went in a single month, compared with previous months, plus top payees, largest expenses and budgets. It shows the latest month by default; use the time filter or the links at the top to pick another one.

`dashboards.yaml` has the layout and `dashboards.js` the queries and charts. Settings like the asset groups are at the top of `dashboards.js`.

The extension is enabled in the ledger with:

```
1998-01-01 custom "fava-extension" "fava_dashboards" "{
  'config': '../dashboards/dashboards.yaml'
}"
```

## Deployment

Fava runs in Docker on my home server. Pushing to the `release` branch builds the image and publishes it to `ghcr.io/itsshunya/personal-finances`. It serves `/data/main.bean` on port 5000.

The ledger isn't in the image. Copy `local.mk.example` to `local.mk`, set the server, and `make deploy` copies the committed ledger and dashboards into the container. Fava reloads them on its own. `make restart` and `make shell` are there too.

## Contributing

This is mostly for my own use, but tips and suggestions are welcome. Open an issue if you have any.

## License

[Apache-2.0](./LICENSE). Use and modify it as you like, but please give credit.

## Acknowledgments

Thanks to the Beancount community, and to *redstreet* for the importers this started from.
