from .v1 import V1Model
from .v2 import V2Model

# compound별 가중치: 열화가 빠른 타이어일수록 v2(실측) 의존도 높임
# alpha = v2 비중, (1 - alpha) = prior(v1) 비중
COMPOUND_ALPHA = {
    "SOFT":         0.85,
    "MEDIUM":       0.70,
    "HARD":         0.55,
    "INTERMEDIATE": 0.60,
    "WET":          0.60,
}
DEFAULT_ALPHA = 0.70

_v1 = V1Model()
_v2 = V2Model()


class HybridModel:
    name = "hybrid"

    def predict(
        self,
        lap_times: list[float],
        compound: str,
        tyre_life: int,
    ) -> float | None:
        deg_v2 = _v2.predict(lap_times, compound, tyre_life)
        deg_v1 = _v1.predict(lap_times, compound, tyre_life)

        if deg_v2 is None:
            return deg_v1  # 랩 수 부족 → v1으로 fallback (None일 수도 있음)

        if deg_v1 is None:
            return deg_v2

        alpha = COMPOUND_ALPHA.get(str(compound).upper(), DEFAULT_ALPHA)
        blended = alpha * deg_v2 + (1 - alpha) * deg_v1
        return round(blended, 4)
