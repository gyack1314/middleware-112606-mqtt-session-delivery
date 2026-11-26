"""仿真器短名入口，核心实现见 :mod:`simulation_client`。"""

from simulation_client import (
    ScriptRunner,
    Simulation,
    SimulationClient,
    main,
    run,
    run_scenario,
    run_simulation,
)

__all__ = [
    "ScriptRunner",
    "Simulation",
    "SimulationClient",
    "run_scenario",
    "run_simulation",
    "run",
    "main",
]


if __name__ == "__main__":
    raise SystemExit(main())
