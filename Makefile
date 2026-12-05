# Server settings go in local.mk (see local.mk.example).
-include local.mk

FAVA_SSH ?= $(error FAVA_SSH is not set, see local.mk.example)
FAVA_CONTAINER ?= fava
REF ?= HEAD

# Month to import, defaults to last month.
MONTH ?= $(shell date -d "$$(date +%Y-%m-15) -1 month" +%Y-%m)
YEAR = $(word 1,$(subst -, ,$(MONTH)))

SHELL := bash
.SHELLFLAGS := -eu -o pipefail -c

EXTRACT = uv run config.py extract -e ledger/main.bean

# $(call extract,documents,bean): skips if there are no documents or the bean
# already exists, so reviewed files are never overwritten. The documents can be
# a pattern, for months with several files.
define extract
	@if [ -z "$(wildcard $(1))" ]; then echo "skip: no $(1)"; \
	elif [ -e $(2) ]; then echo "skip: $(2) already exists"; \
	else mkdir -p $(dir $(2)) && $(EXTRACT) -o $(2) $(wildcard $(1)); fi
endef

.PHONY: help caixabank-ofx payflow-csv identify extract extract-caixabank \
	extract-paypal extract-revolut extract-n26 extract-myinvestor \
	extract-payflow extract-paycheck format prices check lint test \
	test-generate fava deploy restart shell

help:
	@echo "make caixabank-ofx IN=file  convert a CaixaBank CSB43 export to OFX"
	@echo "make payflow-csv IN=files   read Payflow screenshots into a CSV per month"
	@echo "make identify               check the importers find the documents"
	@echo "make extract                extract every bank for MONTH (default $(MONTH))"
	@echo "make extract-<bank>         caixabank, paypal, revolut, n26, myinvestor, payflow"
	@echo "                            or paycheck"
	@echo "make format                 line up the amounts in MONTH's files"
	@echo "make prices                 fetch the daily fund prices since the last run"
	@echo "make check                  run bean-check on the ledger"
	@echo "make lint                   run ruff, same as CI"
	@echo "make test                   check the importers against the samples in tests/"
	@echo "make test-generate          write the expected output for new samples"
	@echo "make fava                   run fava locally"
	@echo "make deploy [REF=branch]    copy the committed ledger and dashboards to the server"
	@echo "make restart                restart fava on the server"
	@echo "make shell                  open a shell in the container"

caixabank-ofx:
	uv run csb2format -f ofx $(IN) documents/CaixaBank/$(MONTH)-CaixaBank.ofx

# Writes documents/Payflow/YYYY-MM-Payflow.csv for every month in the
# screenshots, see src/converters/payflow.py.
payflow-csv:
	uv run python -m src.converters.payflow $(IN) -o documents/Payflow

identify:
	uv run config.py identify documents

extract: extract-caixabank extract-paypal extract-revolut extract-n26 \
	extract-myinvestor extract-payflow extract-paycheck

extract-caixabank:
	$(call extract,documents/CaixaBank/$(MONTH)-CaixaBank.ofx,ledger/Caixabank/$(YEAR)/$(MONTH)-caixabank.bean)

extract-paypal:
	$(call extract,documents/Paypal/$(MONTH)-Paypal.csv,ledger/Paypal/$(YEAR)/$(MONTH)-paypal.bean)

extract-revolut:
	$(call extract,documents/Revolut/$(MONTH)-Revolut.csv,ledger/Revolut/$(YEAR)/$(MONTH)-revolut.bean)

extract-n26:
	$(call extract,documents/N26/Checking/$(MONTH)-N26_Checking.csv,ledger/N26/Checking/$(YEAR)/$(MONTH)-n26.bean)
	$(call extract,documents/N26/Savings/$(MONTH)-N26_Saving.csv,ledger/N26/Saving/$(YEAR)/$(MONTH)-n26.bean)

extract-myinvestor:
	$(call extract,documents/MyInvestor/$(MONTH)-MyInvestor.csv,ledger/MyInvestor/$(YEAR)/$(MONTH)-myinvestor.bean)

extract-payflow:
	$(call extract,documents/Payflow/$(MONTH)-Payflow.csv,ledger/Payflow/$(YEAR)/$(MONTH)-payflow.bean)

# Some months have an extra pay besides the payslip.
extract-paycheck:
	$(call extract,documents/Paycheck/$(MONTH)_*.pdf,ledger/Paycheck/$(YEAR)/$(MONTH)-paycheck.bean)

# Appends the fund prices missing since the last price in the ledger, one
# per weekday, for every commodity with a `price:` source in accounts.bean.
# Yahoo repeats the last price on days it doesn't have yet, uniq drops them.
FORMAT_FILES = $(wildcard ledger/*/$(YEAR)/$(MONTH)-*.bean \
	ledger/N26/*/$(YEAR)/$(MONTH)-*.bean)

# Lines up the amounts in MONTH's files, see src/util/align.py.
format:
	uv run python -m src.util.align $(FORMAT_FILES)

prices:
	uv run bean-price --update ledger/main.bean | uniq >> ledger/prices.bean

check:
	uv run bean-check ledger/main.bean

lint:
	uv run ruff check .
	uv run ruff format --check .

test:
	uv run python -m tests.importers test
	uv run python -m tests.converters

test-generate:
	uv run python -m tests.importers generate

fava:
	uv run fava ledger/main.bean

# The ledger is a submodule, so it's archived from its own repo.
deploy:
	git -C ledger archive HEAD | ssh $(FAVA_SSH) docker exec -i $(FAVA_CONTAINER) tar -x -C /data
	git archive $(REF) dashboards | ssh $(FAVA_SSH) docker exec -i $(FAVA_CONTAINER) tar -x -C /

restart:
	ssh -t $(FAVA_SSH) docker restart $(FAVA_CONTAINER)

shell:
	ssh -t $(FAVA_SSH) docker exec -it $(FAVA_CONTAINER) bash
