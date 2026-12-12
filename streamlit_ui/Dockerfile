FROM python:3.11-slim-bookworm
WORKDIR /app
COPY streamlit_ui/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY streamlit_ui/app.py streamlit_ui/pipeline.py streamlit_ui/style.css ./
COPY streamlit_ui/config.toml .streamlit/config.toml
COPY kafka/producer.py kafka/event.schema.json ./
EXPOSE 8501
CMD ["streamlit", "run", "app.py", "--server.address=0.0.0.0"]
