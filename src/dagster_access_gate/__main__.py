"""`python -m dagster_access_gate`: the same as the `dagster-access-gate` command.

It is for a tool that runs a module, such as `memray run -m dagster_access_gate`.
"""

from dagster_access_gate.server import main

if __name__ == "__main__":
    main()
