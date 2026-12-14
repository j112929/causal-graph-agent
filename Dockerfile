FROM python:3.12-slim
WORKDIR /app
COPY causal_graph_agent ./causal_graph_agent
COPY tests ./tests
RUN python -m unittest discover -s tests -v
ENTRYPOINT ["python", "-m", "causal_graph_agent.demo"]
CMD ["--output", "/app/results"]
