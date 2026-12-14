FROM python:3.12-slim
WORKDIR /app
COPY requirements-lock.txt ./
RUN python -m pip install --no-cache-dir -r requirements-lock.txt
COPY causal_graph_agent ./causal_graph_agent
COPY tests ./tests
RUN python -m unittest discover -s tests -v
ENTRYPOINT ["python", "-m", "causal_graph_agent.demo"]
CMD ["--output", "/app/results"]
