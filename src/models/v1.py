class V1Model:
    name = "v1"

    def predict(
        self,
        lap_times: list[float],
        compound: str,
        tyre_life: int,
    ) -> float | None:
        if len(lap_times) < 2:
            return None
        laps_driven = len(lap_times) - 1
        return round((lap_times[-1] - lap_times[0]) / laps_driven, 4)
