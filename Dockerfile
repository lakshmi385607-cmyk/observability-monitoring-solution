FROM python:3.12-slim
WORKDIR /app
COPY pyproject.toml ./
COPY src ./src
RUN pip install --no-cache-dir ".[snowflake,databricks]"
USER 10001
CMD ["python", "-m", "obsexport"]
