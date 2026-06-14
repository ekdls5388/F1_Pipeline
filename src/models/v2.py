import numpy as np

MIN_LAPS = 3


class V2Model:
    name = "v2"

    def predict(
        self,
        lap_times: list[float],
        compound: str,
        tyre_life: int,
    ) -> float | None:
        if len(lap_times) < MIN_LAPS:
            return None

        times = np.array(lap_times, dtype=float)

        # IQR 필터: 사고·SC 등 이상치 제거
        q1, q3 = np.percentile(times, [25, 75])
        iqr = q3 - q1
        mask = (times >= q1 - 1.5 * iqr) & (times <= q3 + 1.5 * iqr)
        filtered = times[mask]

        if len(filtered) < MIN_LAPS:
            # 이상치 제거 후 데이터 부족 → 필터 없이 전체로 재시도
            filtered = times

        laps = np.arange(len(filtered), dtype=float)
        slope, _ = np.polyfit(laps, filtered, deg=1)
        return round(float(slope), 4)
