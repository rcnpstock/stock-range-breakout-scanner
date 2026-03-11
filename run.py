"""Entry point script for Stock Scanner Backend."""
import uvicorn
from app.config import settings


def main():
    uvicorn.run(
        "app.main:app",
        host=settings.host,
        port=settings.port,
        workers=settings.workers,
        log_level=settings.log_level,
        reload=False,
    )


if __name__ == "__main__":
    main()
