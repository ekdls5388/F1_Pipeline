"""
F1 Degradation Model Server
- POST /predict : lap_times + compound + tyre_life → deg_rate
- GET  /health  : 서버 상태 + 로드된 모델 이름
- MODEL 환경변수로 모델 선택 (기본: hybrid)

실행:
  MODEL=hybrid uvicorn src.model_server.main:app --host 0.0.0.0 --port 8000
"""

import os
import sys
import time
import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI
from pydantic import BaseModel

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", ".."))
from src.models.registry import get_model
from src.models.base import DegradationModel

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(message)s",
)
log = logging.getLogger(__name__)

_model: DegradationModel | None = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    global _model
    _model = get_model()
    log.info(f"[model-server] 모델 로드: {_model.name}")
    yield


app = FastAPI(title="F1 Degradation Model Server", lifespan=lifespan)


class PredictRequest(BaseModel):
    lap_times: list[float]
    compound: str
    tyre_life: int


class PredictResponse(BaseModel):
    deg_rate: float | None
    model: str
    latency_ms: float


@app.get("/health")
def health():
    return {"status": "ok", "model": _model.name if _model else "not_loaded"}


@app.post("/predict", response_model=PredictResponse)
def predict(req: PredictRequest):
    t0 = time.perf_counter()
    deg_rate = _model.predict(req.lap_times, req.compound, req.tyre_life)
    latency_ms = round((time.perf_counter() - t0) * 1000, 3)
    return PredictResponse(deg_rate=deg_rate, model=_model.name, latency_ms=latency_ms)
