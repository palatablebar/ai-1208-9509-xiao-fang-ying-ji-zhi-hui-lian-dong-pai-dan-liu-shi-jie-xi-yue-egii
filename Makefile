.PHONY: test demo bench fuzz serve clean

test:
	PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v

demo:
	PYTHONPATH=src python3 -m fire_dispatch_fsm.cli demo

bench:
	PYTHONPATH=src python3 -m fire_dispatch_fsm.cli bench --items 600

fuzz:
	PYTHONPATH=src python3 -m fire_dispatch_fsm.cli fuzz --seed 42 --iterations 40

serve:
	PYTHONPATH=src python3 -m fire_dispatch_fsm.cli serve --host 0.0.0.0 --port 8000

clean:
	find . -type d -name "__pycache__" -exec rm -rf {} +
