FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY app ./app
COPY sample ./sample

EXPOSE 8000

# 默认启动网关；电表服务用同一镜像以 sample.meter_server 模块启动
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]
