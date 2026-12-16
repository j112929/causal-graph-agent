FROM python:3.12-slim
WORKDIR /app
COPY requirements-lock.txt requirements-ray.txt ./
ARG INSTALL_RAY=false
RUN python -m pip install --no-cache-dir -r requirements-lock.txt && if [ "$INSTALL_RAY" = "true" ]; then python -m pip install --no-cache-dir -r requirements-ray.txt; fi
COPY causal_graph_agent ./causal_graph_agent
COPY tests ./tests
RUN python -m unittest discover -s tests -v
ENTRYPOINT ["python", "-m", "causal_graph_agent.demo"]
CMD ["--output", "/app/results"]
