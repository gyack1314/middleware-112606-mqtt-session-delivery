"""短名兼容入口，仿真客户端定义见 :mod:`simulation_client`。"""

from simulation_client import ScriptRunner, Simulation, SimulationClient, main

__all__ = ["SimulationClient", "Simulation", "ScriptRunner", "main"]


if __name__ == "__main__":
    raise SystemExit(main())
