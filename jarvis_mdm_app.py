"""ASGI entrypoint: the JARVIS app plus the /mdm routes.

Also applies default RSS feeds when JARVIS_RSS_FEEDS is unset. jarvis.py reads
RSS_FEEDS at collection time, so filling the list here takes effect without
editing that file. The same defaults are in patches/rss-defaults-and-utc-z.patch
(PR #6) for a permanent change inside jarvis.py.
"""

import jarvis
from jarvis import app
from jarvis_mdm_api import init_mdm, router

DEFAULT_RSS_FEEDS = [
    "https://hnrss.org/frontpage",
    "https://feeds.bbci.co.uk/news/rss.xml",
    "https://rss.nytimes.com/services/xml/rss/nyt/HomePage.xml",
    "https://techcrunch.com/feed/",
    "https://www.theverge.com/rss/index.xml",
    "https://arstechnica.com/feed/",
    "https://lwn.net/headlines/rss",
]

if not jarvis.RSS_FEEDS:
    jarvis.RSS_FEEDS[:] = DEFAULT_RSS_FEEDS

init_mdm()
app.include_router(router)
