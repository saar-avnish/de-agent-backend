"""Run the API server: ``python -m de_agent`` or the ``de-agent-api`` console script."""

import os


def main() -> None:
    import uvicorn

    uvicorn.run(
        "de_agent.main:app",
        host=os.environ.get("BACKEND_HOST", "127.0.0.1"),
        port=int(os.environ.get("BACKEND_PORT", "8000")),
        reload=os.environ.get("BACKEND_RELOAD", "").lower() in {"1", "true", "yes"},
    )


if __name__ == "__main__":
    main()
