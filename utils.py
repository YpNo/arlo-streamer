"""
This module contains utility functions for the application.
"""
import aiohttp


async def download_file(url, dest_filename):
    """
    Downloads a file from a URL to a destination filename asynchronously.
    """
    async with aiohttp.ClientSession() as session:
        async with session.get(url) as response:
            if response.status == 200:
                # Read file data
                with open(dest_filename, 'wb') as f:
                    while True:
                        chunk = await response.content.read(1024)
                        if not chunk:
                            break
                        f.write(chunk)
                return True
            else:
                return False
