"""ASGI entrypoint: the JARVIS app plus the /mdm routes."""

from jarvis import app
from jarvis_mdm_api import init_mdm, router

init_mdm()
app.include_router(router)
