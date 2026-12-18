"""Read-only GitHub package folder listing."""

from fastapi import APIRouter, HTTPException
import requests

from . import config as settings, state

router = APIRouter(tags=["Packages"])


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
