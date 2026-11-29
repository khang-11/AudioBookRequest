"""Background sync: download progress + library availability.

Two things the API cannot answer on its own:

1. **Progress.** AudioBookRequest hands a grab to Prowlarr and forgets about it.
   With `ABR_DOWNLOAD_CLIENT__TYPE=transmission` we remember the torrent info
   hash of the grabbed release and ask the download client how it is doing, so
   `download_state` / `download_progress` on a book are real numbers.

2. **Availability.** `fulfilled` used to mean "a download was started", which
   fired "your book is ready" notifications too early. The `fulfilled` flag is
   now set only once Audiobookshelf reports the book in the library, checked
   here on a timer instead of only when somebody searches.

Both jobs are no-ops when the relevant integration is not configured.
"""

from datetime import UTC, datetime, timedelta

from aiohttp import ClientSession
from sqlalchemy import or_
from sqlmodel import col, select

from app.internal.audiobookshelf.client import abs_book_exists
from app.internal.audiobookshelf.config import abs_config
from app.internal.download_client import TransmissionClient
from app.internal.models import Audiobook, AudiobookRequest
from app.internal.prowlarr.util import ProwlarrMisconfigured
from app.util.db import get_session
from app.util.log import logger

DOWNLOAD_SYNC_SECONDS = 20
"""How often active downloads are polled."""

LIBRARY_SYNC_SECONDS = 120
"""How often Audiobookshelf is asked about unfinished books."""

LIBRARY_RECHECK_MINUTES = 5
"""Don't ask Audiobookshelf about the same book more often than this."""

LIBRARY_BATCH_SIZE = 15
"""Books checked per tick, to stay polite to Audiobookshelf."""


async def sync_downloads() -> None:
    client = TransmissionClient.from_settings()

    if client is None:
        return

    with next(get_session()) as session:
        books = session.exec(
            select(Audiobook)
            .where(col(Audiobook.download_hash).is_not(None))
            .where(
                or_(
                    col(Audiobook.download_state).is_(None),
                    col(Audiobook.download_state).not_in(["complete", "error"]),
                )
            )
            .limit(25)
        ).all()

        if not books:
            return

        async with ClientSession() as client_session:
            for book in books:
                assert book.download_hash is not None

                try:
                    status = await client.get_torrent(
                        client_session, book.download_hash
                    )
                except Exception as e:
                    logger.error(
                        "Failed to poll download client",
                        asin=book.asin,
                        error=str(e),
                    )
                    continue

                book.download_updated_at = datetime.now(UTC)

                if status is None:
                    # Torrent is gone from the client (removed after import, most
                    # likely). Leave the state alone and let the library sync
                    # decide whether the book made it.
                    session.add(book)
                    continue

                book.download_state = status.state
                book.download_progress = status.progress

                if status.state == "error":
                    logger.warning(
                        "Download failed",
                        asin=book.asin,
                        title=status.name,
                        error=status.error,
                    )

                session.add(book)
                logger.debug(
                    "Download progress",
                    asin=book.asin,
                    state=status.state,
                    progress=round(status.progress, 3),
                )

            session.commit()


async def sync_library() -> None:
    with next(get_session()) as session:
        if not abs_config.is_valid(session):
            return

        cutoff = datetime.now(UTC) - timedelta(minutes=LIBRARY_RECHECK_MINUTES)

        books = session.exec(
            select(Audiobook)
            .where(Audiobook.fulfilled == False)
            .where(
                or_(
                    col(Audiobook.library_checked_at).is_(None),
                    col(Audiobook.library_checked_at) < cutoff,
                )
            )
            .where(col(Audiobook.asin).in_(select(AudiobookRequest.asin)))
            .limit(LIBRARY_BATCH_SIZE)
        ).all()

        if not books:
            return

        async with ClientSession() as client_session:
            for book in books:
                book.library_checked_at = datetime.now(UTC)

                try:
                    exists = await abs_book_exists(session, client_session, book)
                except Exception as e:
                    logger.error(
                        "Failed to check Audiobookshelf for book",
                        asin=book.asin,
                        error=str(e),
                    )
                    session.add(book)
                    continue

                if exists:
                    book.fulfilled = True
                    if book.download_state != "complete":
                        book.download_state = "complete"
                    if book.download_progress is not None:
                        book.download_progress = 1.0
                    logger.info(
                        "Book is now in the Audiobookshelf library",
                        asin=book.asin,
                        title=book.title,
                    )

                session.add(book)

            session.commit()


async def sync_once() -> None:
    """Runs both jobs, sharing nothing but the idea of "keep the DB honest"."""
    try:
        await sync_downloads()
    except ProwlarrMisconfigured as e:
        logger.debug("Skipping download sync: Prowlarr not configured", error=str(e))
    except Exception as e:
        logger.error("Download sync failed", error=str(e))

    try:
        await sync_library()
    except Exception as e:
        logger.error("Library sync failed", error=str(e))
