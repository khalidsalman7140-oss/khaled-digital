"""Compatibility entrypoint for the private vision page.

Camera access and image analysis are served from the authenticated dashboard
at /vision. The former standalone server exposed captures publicly and is
intentionally no longer used.
"""

import asyncio

from dashboard import main


if __name__ == "__main__":
    asyncio.run(main())
