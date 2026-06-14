from typing import Protocol, runtime_checkable


@runtime_checkable
class DegradationModel(Protocol):
    name: str

    def predict(
        self,
        lap_times: list[float],
        compound: str,
        tyre_life: int,
    ) -> float | None:
        """
        스틴트 내 랩타임 리스트를 받아 열화율(s/lap)을 반환.
        데이터 부족 등으로 계산 불가능하면 None.
        """
        ...
