FROM python:3.11-slim

# # System deps (ssl/certs)
# RUN apt-get update && apt-get install -y --no-install-recommends \
#     ca-certificates \
#  && rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY requirements.txt requirements.txt

RUN python -m venv .venv

RUN .venv/bin/pip install -r requirements.txt

# Copy service code
COPY . .

RUN echo 'source /app/.venv/bin/activate' >> /root/.bashrc

CMD [ "tail", "-f", "/dev/null" ]

# Run the API
# uvicorn main:app --host 0.0.0.0 --port 8000
