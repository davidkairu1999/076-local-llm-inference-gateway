"""Run actual gateway HTTP requests from an installed package."""

import json

from llmgateway.demo import run_demo

if __name__ == "__main__":
    print(json.dumps(run_demo(), indent=2))
