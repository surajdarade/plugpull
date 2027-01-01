"""Run the local effect oracle with Uvicorn."""

import uvicorn

if __name__ == "__main__":
    uvicorn.run(
        "plugpull.sim.oracle.app:app",
        host="127.0.0.1",
        port=8765,
        reload=False,
    )
