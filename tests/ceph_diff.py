import argparse
import json
from pathlib import Path
from xml.etree import ElementTree


def statuses(path):
    cases = {}
    for case in ElementTree.parse(path).iter("testcase"):
        module = case.attrib["classname"].split(".")[-1]
        name = f"s3tests/functional/{module}.py::{case.attrib['name']}"
        if name in cases:
            raise ValueError(f"duplicate case {name}")
        cases[name] = next((state for state in ("failure", "error", "skipped")
                            if case.find(state) is not None), "passed")
    if not cases:
        raise ValueError(f"no cases in {path}")
    return cases


def compare(before, after):
    changes = {}
    for name in sorted(before.keys() | after.keys()):
        old, new = before.get(name, "absent"), after.get(name, "absent")
        if old != new:
            changes.setdefault(f"{old}_to_{new}", []).append(name)
    return dict(baseline_cases=len(before), current_cases=len(after), changes=changes)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Compare Ceph JUnit outcomes without printing errors or credentials")
    parser.add_argument("baseline", type=Path)
    parser.add_argument("current", type=Path)
    args = parser.parse_args()
    print(json.dumps(compare(statuses(args.baseline), statuses(args.current)), indent=2))
