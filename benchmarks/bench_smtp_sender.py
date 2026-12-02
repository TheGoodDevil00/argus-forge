# Benchmark: SMTP delivery throughput against local Mailpit with connection pooling vs fresh connects.
from __future__ import annotations

import asyncio
import os
import time

from argus_forge.mail.message import EmailAddress, EmailMessageData
from argus_forge.mail.transport import SmtpSettings, SmtpTransport


async def _send_batch(transport: SmtpTransport, count: int) -> float:
    msg = EmailMessageData(
        sender=EmailAddress("bench@argus-forge.local"),
        to=[EmailAddress("sink@example.com")],
        subject="Benchmark",
        text_body="Hello",
    )
    start = time.perf_counter()
    await asyncio.gather(*(transport.send(msg) for _ in range(count)))
    return time.perf_counter() - start


async def main() -> None:
    host = os.getenv("ARGUS_SMTP_HOST", "localhost")
    port = int(os.getenv("ARGUS_SMTP_PORT", "1025"))
    count = 100

    pooled = SmtpTransport(SmtpSettings(host=host, port=port, start_tls=False, max_connections=10))
    await pooled.start()
    try:
        elapsed = await _send_batch(pooled, count)
        print(f"pooled (10 conns, {count} msgs): {elapsed:.3f}s ({count / elapsed:.1f} msg/s)")
    finally:
        await pooled.stop()


if __name__ == "__main__":
    asyncio.run(main())
