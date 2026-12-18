"""GitHub package browsing and create-only, atomic package uploads."""

import base64
import io
import re
import zipfile
from urllib.parse import quote

from fastapi import APIRouter, HTTPException, Request, Response
import requests
from starlette.concurrency import run_in_threadpool
from starlette.datastructures import UploadFile

from . import config as settings, state

router = APIRouter(tags=["Packages"])
PACKAGE_FILES = ("vsp.bin", "dp.bin", "sig.bin")
PACKAGE_DOWNLOAD_MAX_BYTES = 100 * 1024 * 1024


def package_error(status, code, message):
    state.add_log(f"[PACKAGES][{code}] {message}")
    raise HTTPException(status_code=status, detail=message)


def github_request(method, path="", payload=None, publishing=False, raw=False):
    """Keep upstream errors and credentials out of client responses and logs."""
    headers = {"Accept": "application/vnd.github.raw+json" if raw else "application/vnd.github+json"}
    if settings.GITHUB_TOKEN:
        headers["Authorization"] = f"Bearer {settings.GITHUB_TOKEN}"
    try:
        response = requests.request(
            method, f"https://api.github.com/repos/{settings.PACKAGE_REPOSITORY}{path}",
            headers=headers, json=payload, timeout=(10, 60)
        )
    except requests.RequestException as error:
        if publishing:
            package_error(502, "PUBLISH_UNCONFIRMED",
                          "Publication could not be confirmed. Refresh the repository before retrying.")
        state.add_log(f"[PACKAGES][GITHUB_UNAVAILABLE] {type(error).__name__}")
        raise HTTPException(status_code=502, detail="Unable to reach the package repository.") from error
    if not response.ok:
        if publishing and response.status_code in (409, 422):
            package_error(409, "REPOSITORY_CHANGED",
                          "The repository changed or rejected publication. Refresh before retrying; no files were overwritten.")
        if publishing and response.status_code >= 500:
            package_error(502, "PUBLISH_UNCONFIRMED",
                          "Publication could not be confirmed. Refresh the repository before retrying.")
        messages = {
            401: "GitHub rejected the server token. Ask an administrator to check it.",
            403: "GitHub denied access or its rate limit was reached. Check repository permissions and try later.",
            404: "The repository or package was not found. Refresh and check server repository access.",
            409: "The repository is empty or unavailable. Initialize its default branch first.",
            422: "GitHub rejected the package. Check file sizes and repository branch rules.",
            429: "GitHub's rate limit was reached. Try again later.",
        }
        package_error(502, "GITHUB_REJECTED", messages.get(
            response.status_code, "GitHub could not complete the package request."))
    if raw:
        return response.content
    try:
        return response.json()
    except ValueError as error:
        message = ("Publication could not be confirmed. Refresh the repository before retrying."
                   if publishing else "GitHub returned an invalid package response.")
        state.add_log("[PACKAGES][INVALID_RESPONSE] Invalid GitHub JSON")
        raise HTTPException(status_code=502, detail=message) from error


def github_field(data, field):
    value = data.get(field) if isinstance(data, dict) else None
    if not isinstance(value, str) or not value:
        package_error(502, "INVALID_RESPONSE", "GitHub returned incomplete repository information.")
    return value


def validate_package_name(name, uploading=False):
    if (not name or len(name) > 255 or name in (".", "..") or "/" in name or "\\" in name
            or any(ord(character) < 32 or ord(character) == 127 for character in name)):
        package_error(422, "INVALID_NAME", "Use a single package folder name, not a path.")
    if uploading and not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,254}", name):
        package_error(422, "INVALID_NAME",
                      "Folder names must start with a letter or number and use only letters, numbers, dots, underscores or hyphens.")


@router.get("/package_repository")
def get_package_repository():
    return {
        "repository": settings.PACKAGE_REPOSITORY,
        "max_file_bytes": settings.PACKAGE_FILE_MAX_BYTES,
        "upload_enabled": bool(settings.GITHUB_TOKEN),
    }


@router.get("/packages")
def get_packages():
    headers = {"Accept": "application/vnd.github+json"}
    if settings.GITHUB_TOKEN:
        headers["Authorization"] = f"Bearer {settings.GITHUB_TOKEN}"
    try:
        response = requests.get(
            f"https://api.github.com/repos/{settings.PACKAGE_REPOSITORY}/contents/",
            headers=headers, timeout=15
        )
        response.raise_for_status()
        entries = response.json()
    except (requests.RequestException, ValueError) as error:
        state.add_log(f"[PACKAGES][FETCH_FAILED] {type(error).__name__}: {error}")
        raise HTTPException(status_code=502, detail="Unable to load package folders from GitHub.") from error
    if not isinstance(entries, list) or any(
        not isinstance(entry, dict) or not isinstance(entry.get("name"), str)
        or not isinstance(entry.get("type"), str) for entry in entries
    ):
        state.add_log("[PACKAGES][INVALID_RESPONSE] GitHub did not return a directory listing")
        raise HTTPException(status_code=502, detail="GitHub returned an invalid package directory listing.")
    return {"packages": sorted(entry["name"] for entry in entries if entry["type"] == "dir")}


def list_package_entries(package_name):
    validate_package_name(package_name)
    entries = github_request("GET", f"/contents/{quote(package_name, safe='')}")
    if not isinstance(entries, list) or any(
        not isinstance(entry, dict) or not isinstance(entry.get("name"), str)
        or not isinstance(entry.get("type"), str)
        or (entry["type"] == "file" and (
            type(entry.get("size")) is not int or entry["size"] < 0))
        for entry in entries
    ):
        package_error(502, "INVALID_RESPONSE", "GitHub returned an invalid package file listing.")
    return [{"name": entry["name"], "size": entry["size"]}
            for entry in entries if entry["type"] == "file"]


@router.get("/packages/{package_name}")
def get_package_files(package_name: str):
    files = list_package_entries(package_name)
    missing = [name for name in PACKAGE_FILES
               if not any(file["name"] == name and file["size"] > 0 for file in files)]
    return {"package_name": package_name, "files": files, "missing": missing}


@router.get("/packages/{package_name}/download")
def download_package(package_name: str):
    files = list_package_entries(package_name)
    if not files:
        package_error(404, "PACKAGE_EMPTY", "The package folder has no files to download.")
    if sum(file["size"] for file in files) > PACKAGE_DOWNLOAD_MAX_BYTES:
        package_error(413, "DOWNLOAD_TOO_LARGE", "The package folder is too large to download as a zip.")
    archive = io.BytesIO()
    with zipfile.ZipFile(archive, "w", zipfile.ZIP_DEFLATED) as bundle:
        for file in files:
            content = github_request(
                "GET", f"/contents/{quote(package_name, safe='')}/{quote(file['name'], safe='')}", raw=True)
            bundle.writestr(f"{package_name}/{file['name']}", content)
    fallback = re.sub(r"[^A-Za-z0-9._-]", "_", package_name)
    state.add_log(f"[PACKAGES][DOWNLOADED] folder={package_name}")
    return Response(archive.getvalue(), media_type="application/zip", headers={
        "Content-Disposition": f"attachment; filename=\"{fallback}.zip\"; filename*=UTF-8''{quote(package_name, safe='')}.zip",
        "Cache-Control": "no-store",
    })


@router.post("/packages", status_code=201)
async def upload_package(request: Request):
    if not settings.GITHUB_TOKEN:
        package_error(503, "UPLOAD_DISABLED",
                      "Package uploads are disabled. Configure GITHUB_TOKEN on the server.")
    content_length = request.headers.get("content-length", "")
    if not content_length.isascii() or not content_length.isdecimal() or request.headers.get("transfer-encoding"):
        package_error(411, "LENGTH_REQUIRED", "The package upload requires a Content-Length header.")
    if len(content_length) > 12 or int(content_length) > len(PACKAGE_FILES) * settings.PACKAGE_FILE_MAX_BYTES + 64 * 1024:
        package_error(413, "UPLOAD_TOO_LARGE", "The package upload exceeds the total size limit.")
    if request.headers.get("content-type", "").split(";", 1)[0].strip().lower() != "multipart/form-data":
        package_error(415, "INVALID_CONTENT_TYPE", "Send the package name and binaries as a multipart upload.")
    async with request.form(max_files=len(PACKAGE_FILES), max_fields=1) as form:
        package_name = form.get("package_name")
        if not isinstance(package_name, str):
            package_error(422, "INVALID_NAME", "Provide one package folder name.")
        validate_package_name(package_name, uploading=True)
        files = {}
        for file in form.getlist("files"):
            if not isinstance(file, UploadFile) or file.filename not in PACKAGE_FILES or file.filename in files:
                package_error(422, "INVALID_FILES", "Select exactly vsp.bin, dp.bin and sig.bin, without duplicates.")
            if file.size is None or file.size > settings.PACKAGE_FILE_MAX_BYTES:
                package_error(413, "FILE_TOO_LARGE", "Each package file must be 25 MiB or smaller.")
            if file.size == 0:
                package_error(422, "EMPTY_FILE", "Package files must not be empty.")
            files[file.filename] = file
        if len(files) != len(PACKAGE_FILES) or len(form.multi_items()) != len(PACKAGE_FILES) + 1:
            package_error(422, "INVALID_FILES", "Select exactly vsp.bin, dp.bin and sig.bin, without duplicates.")
        return await run_in_threadpool(publish_package, package_name, files)


def publish_package(package_name: str, files: dict[str, UploadFile]):
    repository = github_request("GET")
    branch = quote(github_field(repository, "default_branch"), safe="/")
    ref_path = f"/git/refs/heads/{branch}"
    reference = github_request("GET", f"/git/ref/heads/{branch}")
    parent_sha = github_field(reference.get("object") if isinstance(reference, dict) else None, "sha")
    parent = github_request("GET", f"/git/commits/{parent_sha}")
    base_tree = github_field(parent.get("tree") if isinstance(parent, dict) else None, "sha")
    root = github_request("GET", f"/git/trees/{base_tree}")
    entries = root.get("tree") if isinstance(root, dict) else None
    if (not isinstance(entries, list) or root.get("truncated") is not False
            or any(not isinstance(entry, dict) or not isinstance(entry.get("path"), str) for entry in entries)):
        package_error(502, "INVALID_RESPONSE", "Unable to verify existing package folders. Nothing was published.")
    if any(entry["path"].casefold() == package_name.casefold() for entry in entries):
        package_error(409, "PACKAGE_EXISTS", "That package folder already exists. Choose a new name; existing files are never overwritten.")

    tree_entries = []
    for name in PACKAGE_FILES:
        blob = github_request("POST", "/git/blobs", {
            "content": base64.b64encode(files[name].file.read()).decode("ascii"), "encoding": "base64"
        })
        tree_entries.append({
            "path": f"{package_name}/{name}", "mode": "100644", "type": "blob",
            "sha": github_field(blob, "sha"),
        })
    tree = github_request("POST", "/git/trees", {"base_tree": base_tree, "tree": tree_entries})
    commit = github_request("POST", "/git/commits", {
        "message": f"Add package {package_name}", "tree": github_field(tree, "sha"), "parents": [parent_sha]
    })
    commit_sha = github_field(commit, "sha")
    # One non-forced ref update publishes all files, or loses safely to a concurrent update.
    published = github_request("PATCH", ref_path, {"sha": commit_sha, "force": False}, publishing=True)
    published_object = published.get("object") if isinstance(published, dict) else None
    if not isinstance(published_object, dict) or published_object.get("sha") != commit_sha:
        package_error(502, "PUBLISH_UNCONFIRMED",
                      "Publication could not be confirmed. Refresh the repository before retrying.")
    state.add_log(f"[PACKAGES][CREATED] folder={package_name}")
    return {"status": "created", "package_name": package_name, "commit": commit_sha}
