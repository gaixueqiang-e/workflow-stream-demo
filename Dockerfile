# Build from this directory:
#   docker build --platform linux/amd64 --pull=false \
#     -t registry.ainnovation.com/bg_cto/workflow-stream-demo:bg .
#   docker run --rm -p 5500:5500 --name workflow-stream-demo \
#     registry.ainnovation.com/bg_cto/workflow-stream-demo:bg

ARG BASE_PLATFORM=linux/amd64
ARG NGINX_IMAGE=nginx:1.29.4
FROM --platform=${BASE_PLATFORM} ${NGINX_IMAGE}

WORKDIR /app

COPY nginx.conf /app/public/workflow-stream-demo/nginx.conf
COPY index.html /app/public/workflow-stream-demo/index.html
COPY workflow-stream-client.js /app/public/workflow-stream-demo/workflow-stream-client.js
COPY workflow_stream_client.py /app/public/workflow-stream-demo/workflow_stream_client.py

EXPOSE 80

HEALTHCHECK --interval=30s --timeout=3s --start-period=5s --retries=3 \
  CMD curl -fsS -o /dev/null http://127.0.0.1:5500/workflow-stream-demo/ || exit 1

CMD ["nginx", "-p", "/app/", "-c", "public/workflow-stream-demo/nginx.conf"]
