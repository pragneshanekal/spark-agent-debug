JAVA_HOME ?= $(shell /usr/libexec/java_home -v 17 2>/dev/null)
export JAVA_HOME
PY = uv run python
SPARK_HOME = $(shell uv run python -c "import pyspark,os;print(os.path.dirname(pyspark.__file__))")

.PHONY: setup data baseline bench report compare history-server stop-history-server

setup:
	uv sync

data:
	$(PY) tools/gen_data.py

baseline:
	$(PY) tools/bench.py --set-baseline --label "$(or $(LABEL),baseline)"

bench:
	$(PY) tools/bench.py --label "$(LABEL)"

report:
	$(PY) tools/diag.py --raw $(RUN)/raw.json

compare:
	$(PY) tools/diag.py --compare $(A) $(B)

history-server:
	SPARK_HOME=$(SPARK_HOME) SPARK_HISTORY_OPTS="-Dspark.history.fs.logDirectory=file://$(CURDIR)/eventlogs" \
	  $(SPARK_HOME)/sbin/start-history-server.sh && echo "History Server: http://localhost:18080"

stop-history-server:
	SPARK_HOME=$(SPARK_HOME) $(SPARK_HOME)/sbin/stop-history-server.sh
