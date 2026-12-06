FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    RERUN_DATA_DIR=/workspace/data \
    RERUN_REGRESSION_DIR=/workspace/regression

WORKDIR /workspace

COPY requirements.txt /workspace/requirements.txt
RUN pip install -r /workspace/requirements.txt

COPY app /workspace/app
COPY regression /workspace/regression

RUN mkdir -p /workspace/data

EXPOSE 8000

# 单 worker：进程句柄与轮次状态保存在进程内存中
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000", "--workers", "1"]
