FROM python:3.13-slim

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY app.py .
COPY familysql.py .
COPY static/ ./static/
RUN mkdir -p /app/data

ENV BRIDGE_DATA_DIR=/app/data
ENV PYTHONUNBUFFERED=1
EXPOSE 8765

# 默认绑定 127.0.0.1 由 compose 的端口映射控制；容器内监听 0.0.0.0 才能被宿主机访问
CMD ["uvicorn", "app:app", "--host", "0.0.0.0", "--port", "8765"]
