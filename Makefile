.PHONY: test demo bench fault-replay snapshot-demo snapshot-bench serve

PYTHONPATH ?= src

test:
	PYTHONPATH=$(PYTHONPATH) python3 -m unittest discover -s tests -p "test_*.py" -v

demo:
	PYTHONPATH=$(PYTHONPATH) python3 -m boxvan_salvage_eval.cli demo

bench:
	PYTHONPATH=$(PYTHONPATH) python3 -m boxvan_salvage_eval.cli bench --items 500

fault-replay:
	PYTHONPATH=$(PYTHONPATH) python3 -m boxvan_salvage_eval.cli fault-replay

snapshot-demo:
	PYTHONPATH=$(PYTHONPATH) python3 -m boxvan_salvage_eval.cli snapshot-demo

snapshot-bench:
	PYTHONPATH=$(PYTHONPATH) python3 -m boxvan_salvage_eval.cli snapshot-bench --shards 10000

serve:
	PYTHONPATH=$(PYTHONPATH) python3 -m boxvan_salvage_eval.cli serve --host 0.0.0.0 --port 8000
