FROM python:3.12-slim
WORKDIR /app
COPY pyproject.toml README.md ./
COPY crowdmap ./crowdmap
RUN pip install --no-cache-dir .
ENV CROWDMAP_DB=/data/crowdmap.db
VOLUME /data
EXPOSE 8000
CMD ["uvicorn", "crowdmap.api:create_app", "--factory", "--host", "0.0.0.0", "--port", "8000"]
