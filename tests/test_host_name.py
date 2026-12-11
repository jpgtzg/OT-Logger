import unittest

from lib.host_name import is_placeholder, read_host_name


class Node:
    def __init__(self, *values):
        self.values = list(values)
        self.reads = 0

    async def read_value(self):
        self.reads += 1
        return self.values.pop(0) if len(self.values) > 1 else self.values[0]


class HostNameTest(unittest.IsolatedAsyncioTestCase):
    def test_placeholders(self):
        for value in ("String 102", "String 0", "", "  ", None):
            self.assertTrue(is_placeholder(value), value)
        for value in ("USBALKES02", "String", "String 1 x", "My String 12"):
            self.assertFalse(is_placeholder(value), value)

    async def test_real_name_is_returned_at_once(self):
        node = Node("USBALKES02")
        self.assertEqual(await read_host_name(node, 1, 0.01), ("USBALKES02", True))
        self.assertEqual(node.reads, 1)

    async def test_waits_until_the_agent_writes_the_name(self):
        node = Node("String 102", "String 102", "USBALKES02")
        self.assertEqual(await read_host_name(node, 1, 0.01), ("USBALKES02", True))
        self.assertEqual(node.reads, 3)

    async def test_gives_up_with_the_placeholder(self):
        node = Node("String 102")
        value, ready = await read_host_name(node, 0.05, 0.01)
        self.assertEqual((value, ready), ("String 102", False))
        self.assertGreater(node.reads, 1)


if __name__ == "__main__":
    unittest.main()
