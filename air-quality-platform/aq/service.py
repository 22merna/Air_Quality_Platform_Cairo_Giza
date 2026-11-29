
from fastapi import FastAPI, HTTPException
import threading

from .jobs import run
from .infra import (
    request_process,
    process_queue_status,
    complete_process_generation,
    log,
    alert,
    get,
)

app = FastAPI()

_worker_stop = threading.Event()
_worker_thread = None


def process_worker():
    while not _worker_stop.is_set():
        try:
            status = process_queue_status()
        except Exception as exc:
            log(
                "event_worker_queue_error",
                error_type=type(exc).__name__,
            )
            _worker_stop.wait(10)
            continue

        if not status["pending"]:
            _worker_stop.wait(1)
            continue

        # Coalesce incoming notifications.
        _worker_stop.wait(2)

        if _worker_stop.is_set():
            break

        try:
            status = process_queue_status()

            if not status["pending"]:
                continue

            generation = status["requested_generation"]

            result = run(
                "process",
                batch_id=f"event-{generation}",
            )

            if not isinstance(result, dict):
                raise RuntimeError(
                    "Unexpected processing result"
                )

            failed = int(
                result.get("failed_work_units", 0)
            )
            pending = int(
                result.get("pending_work_units", 0)
            )

            log(
                "event_worker_process_completed",
                generation=generation,
                failed_work_units=failed,
                pending_work_units=pending,
                work_units_processed=result.get(
                    "work_units_processed", 0
                ),
            )

            if failed > 0:
                _worker_stop.wait(30)
                continue

            if pending > 0:
                _worker_stop.wait(1)
                continue

            complete_process_generation(generation)

        except Exception as exc:
            log(
                "event_worker_process_failed",
                error_type=type(exc).__name__,
            )

            try:
                alert(
                    "Event processing worker failed: "
                    + type(exc).__name__
                )
            except Exception:
                pass

            _worker_stop.wait(30)


@app.on_event("startup")
def start_event_worker():
    global _worker_thread

    if _worker_thread and _worker_thread.is_alive():
        return

    _worker_stop.clear()

    _worker_thread = threading.Thread(
        target=process_worker,
        name="aq-event-worker",
        daemon=True,
    )
    _worker_thread.start()


@app.on_event("shutdown")
def stop_event_worker():
    _worker_stop.set()

    if _worker_thread:
        _worker_thread.join(timeout=5)


@app.get("/health")
def health():
    return {"status": "up"}


@app.get("/status")
def pipeline_status():
    try:
        return {
            "runner": {
                "status": "up",
            },
            "poller": get("heartbeat:poller"),
            "consumer": {
                "heartbeat": get("heartbeat:consumer"),
                "connection": get("status:consumer"),
                "last_message": get("last_message:consumer"),
            },
            "processing_queue": process_queue_status(),
        }

    except Exception as exc:
        log(
            "pipeline_status_failed",
            error_type=type(exc).__name__,
        )
        raise HTTPException(
            status_code=500,
            detail="Unable to read pipeline status",
        )


@app.post("/notify")
def notify():
    try:
        generation = request_process()
        return {
            "accepted": True,
            "generation": generation,
        }
    except Exception as exc:
        raise HTTPException(
            status_code=500,
            detail=type(exc).__name__,
        )


@app.post("/run/{job}")
def execute(job: str, batch_id: str = "manual"):
    try:
        return {"result": run(job, batch_id)}
    except Exception as exc:
        raise HTTPException(
            status_code=500,
            detail=type(exc).__name__,
        )
