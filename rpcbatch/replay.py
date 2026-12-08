"""Run the replay scenarios and print per-caller key/value verdicts."""

from __future__ import annotations

import argparse
import asyncio
import sys

from .scenarios import SCENARIOS, Replay, check_caller


async def _run(selected: list[str], verbose: bool) -> int:
    failures = 0
    for scenario in SCENARIOS:
        if selected and scenario["name"] not in selected:
            continue
        reports, problems = await Replay(scenario).run()
        marker = "PASS" if not problems else "FAIL"
        print(f"[{marker}] {scenario['name']}")
        if verbose or problems:
            for name, report in reports.items():
                result = report.result
                if result is None:
                    print(f"    {name}: <no result>")
                    continue
                print(
                    f"    {name}: status={result.status} "
                    f"values={dict(result.values)!r} "
                    f"errors={dict(result.errors)!r} "
                    f"missing={list(result.missing)!r} "
                    f"segments={len(result.deliveries)}"
                )
        for problem in problems:
            print(f"    ! {problem}")
        failures += bool(problems)
    return 1 if failures else 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "scenarios",
        nargs="*",
        help="scenario names to run (default: all): "
        + ", ".join(s["name"] for s in SCENARIOS),
    )
    parser.add_argument("-v", "--verbose", action="store_true")
    args = parser.parse_args(argv)
    return asyncio.run(_run(args.scenarios, args.verbose))


if __name__ == "__main__":
    sys.exit(main())
