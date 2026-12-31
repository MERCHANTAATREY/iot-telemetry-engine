"""Offline comparison: fixed thresholds vs Isolation Forest on SIMULATED telemetry."""
import numpy as np
from sklearn.ensemble import IsolationForest
from sklearn.metrics import f1_score, precision_score, recall_score

WINDOW = 10


def simulate(seed: int, steps: int = 6000, anomalies: bool = True):
    rng = np.random.default_rng(seed)
    temp = rng.normal(66, 4, steps)
    vib = rng.normal(120, 12, steps)
    volt = rng.normal(233, 3, steps)
    label = np.zeros(steps, dtype=int)
    if anomalies:
        for i, start in enumerate(range(200, steps - 100, 200)):
            end = start + 40
            kind = i % 4
            if kind == 0:  # sudden overheating
                temp[start:end] += 30
            elif kind == 1:  # voltage drop
                volt[start:end] -= 40
            elif kind == 2:  # gradual thermal drift
                temp[start:end] += np.linspace(0, 18, end - start)
            else:  # rising vibration
                vib[start:end] += np.linspace(10, 80, end - start)
            label[start:end] = 1
    return np.column_stack([temp, vib, volt]), label


def features(x):
    """Raw readings plus a trailing mean (past values only)."""
    means = np.array([x[max(0, i - WINDOW + 1): i + 1].mean(axis=0) for i in range(len(x))])
    return np.hstack([x, means])


def threshold_rule(x):
    return ((x[:, 0] >= 85) | (x[:, 2] < 210) | (x[:, 2] > 250)).astype(int)


def main():
    train, _ = simulate(seed=1, anomalies=False)
    test, truth = simulate(seed=2)
    model = IsolationForest(n_estimators=200, contamination=0.02, random_state=0)
    model.fit(features(train))
    predictions = {
        "Threshold rule": threshold_rule(test),
        "Isolation Forest": (model.predict(features(test)) == -1).astype(int),
    }
    print(f"Test events: {len(truth)}, anomalous: {truth.sum()}")
    for name, pred in predictions.items():
        print(f"{name:17s} precision={precision_score(truth, pred):.3f} "
              f"recall={recall_score(truth, pred):.3f} f1={f1_score(truth, pred):.3f}")


if __name__ == "__main__":
    main()
