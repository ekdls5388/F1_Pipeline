import os
from .base import DegradationModel
from .v1 import V1Model
from .v2 import V2Model
from .hybrid import HybridModel

_MODELS = {
    "v1":     V1Model,
    "v2":     V2Model,
    "hybrid": HybridModel,
}


def get_model() -> DegradationModel:
    name = os.getenv("MODEL", "hybrid").lower()
    cls = _MODELS.get(name)
    if cls is None:
        raise ValueError(f"알 수 없는 모델: '{name}'. 사용 가능: {list(_MODELS)}")
    return cls()
