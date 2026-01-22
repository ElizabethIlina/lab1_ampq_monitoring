import os
import time
from pathlib import Path

import pandas as pd
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

LOG_PATH = Path(os.getenv("LOG_PATH", "logs/metric_log.csv"))
OUT_PATH = Path(os.getenv("OUT_PATH", "logs/error_distribution.png"))
INTERVAL_SECONDS = float(os.getenv("PLOT_INTERVAL_SECONDS", "15"))

def main() -> None:
    OUT_PATH.parent.mkdir(parents=True, exist_ok=True)
    print(f"[plot] Watching {LOG_PATH} -> writing {OUT_PATH} every {INTERVAL_SECONDS}s", flush=True)

    while True:
        try:
            if not LOG_PATH.exists() or LOG_PATH.stat().st_size == 0:
                time.sleep(INTERVAL_SECONDS)
                continue

            df = pd.read_csv(LOG_PATH)
            if "absolute_error" not in df.columns or df.empty:
                time.sleep(INTERVAL_SECONDS)
                continue

            errors = df["absolute_error"].dropna().astype(float).to_numpy()
            if errors.size == 0:
                time.sleep(INTERVAL_SECONDS)
                continue

            plt.figure(figsize=(8, 5))
            plt.hist(errors, bins=30)
            plt.title("Absolute error distribution")
            plt.xlabel("absolute_error")
            plt.ylabel("count")
            plt.tight_layout()

            tmp_path = OUT_PATH.with_suffix(".tmp.png")
            plt.savefig(tmp_path, dpi=150)
            plt.close()

            tmp_path.replace(OUT_PATH)

            print(f"[plot] Updated histogram. n={errors.size}", flush=True)
        except Exception as e:
            print(f"[plot] ERROR: {e}", flush=True)

        time.sleep(INTERVAL_SECONDS)

if __name__ == "__main__":
    main()