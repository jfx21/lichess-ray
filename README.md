# TODO 
WIP

Struktura repo:
```text
lichess-ray/
├── pyproject.toml
├── Dockerfile
├── docker-compose.yml
├── config/
│   └── datasets.yaml
├── slurm/
│   ├── setup_env.sh
│   ├── ray_lichess.def
│   └── run_ray_plgrid.sbatch
├── src/
│   ├── __init__.py
│   ├── config.py
│   ├── importer.py
│   ├── parser.py
│   ├── aggregators.py
│   ├── baselines.py
│   ├── pipeline.py
│   └── metrics.py
├── experiments/
│   └── run_benchmarks.py
├── notebooks/
│   └── analysis_and_scaling.ipynb
└── data/
    ├── raw/
    ├── shards/
    └── outputs/
```
