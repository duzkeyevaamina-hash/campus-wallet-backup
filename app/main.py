"""HTTP API (FastAPI). Open http://localhost:8000/docs for the Swagger UI."""
from __future__ import annotations

from contextlib import asynccontextmanager
from functools import lru_cache

from fastapi import FastAPI, File, Request, UploadFile
from fastapi.concurrency import run_in_threadpool
from fastapi.responses import JSONResponse, Response

from .catalogue import Catalogue
from .config import load_settings
from .service import AppError, BackupService
from .storage import S3Storage


@lru_cache
def get_service() -> BackupService:
    s = load_settings()
    catalogue = Catalogue(s.catalogue_path)
    catalogue.init_schema()
    storage = S3Storage(s.minio_endpoint, s.s3_access_key, s.s3_secret_key, s.s3_region)
    return BackupService(storage, catalogue, s.originals_bucket, s.backup_bucket, s.max_upload_bytes, s.auto_backup)


@asynccontextmanager
async def lifespan(_: FastAPI):
    get_service()  # fail fast at startup if config is wrong
    yield


app = FastAPI(title="Campus Wallet - Receipt Backup & Recovery", version="1.0.0", lifespan=lifespan)


@app.exception_handler(AppError)
async def app_error_handler(_: Request, exc: AppError) -> JSONResponse:
    return JSONResponse(status_code=exc.status, content={"error": exc.code, "detail": exc.message})


@app.get("/health")
def health() -> dict:
    svc = get_service()
    return {
        "status": "ok",
        "originals_bucket": svc.storage.ping(svc.originals_bucket),
        "backup_bucket": svc.storage.ping(svc.backup_bucket),
    }


@app.post("/files", status_code=201)
async def upload_file(file: UploadFile = File(...)) -> dict:
    svc = get_service()
    data = await file.read(svc.max_upload_bytes + 1)  # read at most limit+1 bytes
    return await run_in_threadpool(svc.upload, file.filename, data)


@app.get("/files")
def list_files(limit: int = 50) -> dict:
    return {"files": get_service().catalogue.list_files(max(1, min(limit, 500)))}


@app.get("/files/{file_id}")
def file_details(file_id: str) -> dict:
    return get_service().get_details(file_id)


@app.post("/files/{file_id}/backup", status_code=202)
def trigger_backup(file_id: str) -> dict:
    job, created = get_service().request_backup(file_id)
    return {"job": job, "created": created}


@app.get("/jobs/{job_id}")
def job_status(job_id: int) -> dict:
    job = get_service().catalogue.get_job(job_id)
    if job is None:
        raise AppError(404, "job_not_found", f"No job {job_id}")
    return job


@app.get("/files/{file_id}/verify")
def verify_file(file_id: str) -> dict:
    return get_service().verify(file_id)


@app.delete("/files/{file_id}/original")
def delete_original(file_id: str) -> dict:
    return get_service().delete_original(file_id)


@app.post("/files/{file_id}/restore")
def restore_file(file_id: str) -> dict:
    return get_service().restore(file_id)


@app.get("/files/{file_id}/content")
def download(file_id: str) -> Response:
    record, data = get_service().read_original(file_id)
    return Response(
        content=data,
        media_type=record["content_type"],
        headers={
            "Content-Disposition": f'attachment; filename="{record["original_name"]}"',
            "X-Catalogue-SHA256": record["sha256"],
        },
    )


@app.get("/files/{file_id}/events")
def file_events(file_id: str) -> dict:
    svc = get_service()
    svc._file_or_404(file_id)
    return {"events": svc.catalogue.list_events(file_id)}
