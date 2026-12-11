import asyncio
import importlib.util
import socket
import unittest
from datetime import UTC, datetime

HAS_ASYNCUA = importlib.util.find_spec("asyncua") is not None


@unittest.skipUnless(HAS_ASYNCUA, "asyncua is not installed")
class SubscriptionTriggerTest(unittest.IsolatedAsyncioTestCase):
    async def notifications(self, report_repeats: bool) -> int:
        from asyncua import Client, Server, ua

        from lib.subscription import NodeSubscription, SubscriptionConfig

        with socket.socket() as s:
            s.bind(("127.0.0.1", 0))
            port = s.getsockname()[1]
        url = f"opc.tcp://127.0.0.1:{port}/t"
        server = Server()
        await server.init()
        server.set_endpoint(url)
        idx = await server.register_namespace("t")
        var = await server.nodes.objects.add_variable(ua.NodeId("v", idx), "v", 1.5)
        got = []
        async with server, Client(url) as client:
            config = SubscriptionConfig(
                sampling_interval_ms=50,
                publish_interval_ms=50,
                stale_after_seconds=None,
                report_repeats=report_repeats,
            )
            sub = NodeSubscription(
                client, "[t]", {"v": var.nodeid.to_string()}, config,
                lambda key, data_value, received_at: got.append(key),
            )
            await sub.start()
            await asyncio.sleep(0.3)
            for _ in range(3):
                value = ua.DataValue(
                    ua.Variant(1.5, ua.VariantType.Double),
                    SourceTimestamp=datetime.now(UTC),
                )
                await var.write_value(value)
                await asyncio.sleep(0.3)
            await sub.stop()
        return len(got)

    async def test_default_ignores_a_repeated_value(self):
        self.assertEqual(await self.notifications(False), 1)

    async def test_report_repeats_sees_every_new_timestamp(self):
        self.assertEqual(await self.notifications(True), 4)


if __name__ == "__main__":
    unittest.main()
