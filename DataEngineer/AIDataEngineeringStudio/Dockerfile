FROM python:3.12-slim
WORKDIR /srv/studio
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY app ./app
EXPOSE 8000
# Non-root user
RUN useradd --create-home studio && chown -R studio /srv/studio
USER studio
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]
