FROM python:3.12-slim
WORKDIR /app
COPY node.py ./
USER 65534:65534
EXPOSE 8000
CMD ["python", "-u", "node.py"]
