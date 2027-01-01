FROM python:3.12-slim
WORKDIR /srv
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY lab.py .
USER 65534
ENTRYPOINT ["python", "-u", "lab.py"]
