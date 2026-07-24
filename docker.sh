docker build \
    --platform linux/amd64 \
    --pull=false \
    -t registry.ainnovation.com/bg_cto/workflow-stream-demo:bg \
    .

docker push registry.ainnovation.com/bg_cto/workflow-stream-demo:bg