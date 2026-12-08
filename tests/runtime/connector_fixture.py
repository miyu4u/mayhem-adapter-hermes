"""In-memory MCP tool peer for host-facing runtime tests."""


class ToolPeer:
    def __init__(self, handler):
        self.handler = handler

    def call_tool(self, tool, arguments, *, timeout=2, cancel=None):
        if cancel is not None:
            cancel.check()
        result = self.handler(tool, arguments["action"], arguments["args"], arguments["context"])
        if cancel is not None:
            cancel.check()
        return {"structuredContent": result}

    def list_tools(self, *, cancel=None):
        if cancel is not None:
            cancel.check()
        return {"tools": []}
