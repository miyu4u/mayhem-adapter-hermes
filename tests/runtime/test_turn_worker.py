import unittest

from mayhem_interconnect_adapter_hermes.connector.adapter.interface import CallError
from mayhem_interconnect_adapter_hermes.turn_worker import run_once


PROOF = "a" * 64


def item(text="hello", request_id="request-1"):
    return {"delivery_id": "delivery-1", "message_id": "message-1", "payload": {
        "kind": "rpc.request", "operation": "turn.invoke", "request_id": request_id,
        "payload": {"text": text},
    }}


class WorkerTests(unittest.TestCase):
    def setUp(self):
        self.calls = []
        self.native = []
        self.items = [item()]
        self.claim = {"request_id": "request-1", "status": "running", "claimed": True,
                      "claim_proof": PROOF}
        self.observation = {"completed": True, "final_response": "exact final", "error": None}

    def invoke(self, action, args, context):
        self.calls.append((action, args, context))
        if action == "messages.read":
            return {"items": self.items}
        self.assertEqual(action, "rpc.report")
        if args["report"]["kind"] == "running":
            return self.claim
        return {"request_id": "request-1", "status": "completed"}

    def run_native(self, *, user_message):
        self.native.append(user_message)
        return self.observation

    def run_worker(self):
        return run_once(invoke=self.invoke, context={"session_id": "worker"},
                        run_conversation=self.run_native)

    def test_malformed_and_ambiguous_deliveries_do_not_execute(self):
        bad = [[], [item("")], [item(" ")], [item("x" * 4097)], [item("\ud800")],
               [item(), item()]]
        extra = item()
        extra["payload"]["payload"]["extra"] = 1
        bad.append([extra])
        for items in bad:
            with self.subTest(items=repr(items)):
                self.items, self.calls, self.native = items, [], []
                self.run_worker()
                self.assertEqual(self.native, [])
                self.assertEqual([c[0] for c in self.calls], ["messages.read"])

    def test_finds_ready_turn_beyond_retained_deliveries(self):
        pages = []
        claimed = []
        results = []
        def invoke(action, args, context):
            if action == "messages.read":
                pages.append(args)
                if "cursor" not in args:
                    return {"items": [item(request_id=f"done-{i}") for i in range(100)],
                            "has_more": True, "next_cursor": "second"}
                return {"items": [item(request_id="missing"), item(), item(), item(request_id="race"),
                                  item("second page", "ready"), item(request_id="later")]}
            rid = args["request_id"]
            self.assertEqual(action, "rpc.report")
            if args["report"]["kind"] == "running":
                if rid == "missing":
                    raise CallError("not_found")
                self.assertNotIn(rid, {"request-1", "later"})
                if rid.startswith("done-"):
                    return {"request_id": rid, "claimed": False, "status": "succeeded"}
                claimed.append(rid)
                return {**self.claim, "request_id": rid, "claimed": rid != "race"}
            results.append((rid, args["report"]["result"]))
        run_once(invoke=invoke, context={}, run_conversation=self.run_native)
        self.assertEqual(self.native, ["second page"])
        self.assertEqual(claimed, ["race", "ready"])
        self.assertEqual(results, [("ready", "exact final")])
        self.assertEqual(pages, [{"limit": 100, "include_acked": True},
                                 {"limit": 100, "include_acked": True, "cursor": "second"}])

    def test_repeated_inbox_cursor_stops_without_executing(self):
        def invoke(action, args, context):
            self.calls.append(args.get("cursor"))
            if len(self.calls) > 2:
                raise RuntimeError("unexpected third page")
            return {"items": [], "next_cursor": "repeat", "has_more": True}
        run_once(invoke=invoke, context={}, run_conversation=self.run_native)
        self.assertEqual(self.calls, [None, "repeat"])
        self.assertEqual(self.native, [])

    def test_claim_must_prove_exact_winner(self):
        claims = [None, {}, {**self.claim, "request_id": "other"},
                  {**self.claim, "status": "accepted"}, {**self.claim, "claimed": 1},
                  {**self.claim, "claimed": False}, {**self.claim, "claim_proof": "A" * 64},
                  {**self.claim, "claim_proof": "a" * 63}]
        for claim in claims:
            with self.subTest(claim=claim):
                self.calls, self.native, self.claim = [], [], claim
                self.run_worker()
                self.assertEqual(self.native, [])

    def test_winner_reports_exact_result_once_and_keeps_proof_private(self):
        result = self.run_worker()
        self.assertIsNone(result)
        self.assertEqual(self.native, ["hello"])
        self.assertEqual([c[0] for c in self.calls], ["messages.read", "rpc.report", "rpc.report"])
        self.assertEqual(self.calls[-1][1], {"request_id": "request-1", "report": {
            "kind": "result", "result": "exact final"}, "claim_proof": PROOF})
        self.assertNotIn(PROOF, repr(self.native))
        self.assertNotIn(PROOF, repr(result))
        self.assertTrue(all(PROOF not in repr(call[2]) for call in self.calls))

    def test_preserves_raw_input_and_final_response(self):
        self.items = [item("  raw\ninput \u2603  ")]
        self.observation = {"completed": True, "error": None,
                            "final_response": "  raw\nresponse \u2603  "}
        self.run_worker()
        self.assertEqual(self.native, ["  raw\ninput \u2603  "])
        self.assertEqual(self.calls[-1][1]["report"]["result"], "  raw\nresponse \u2603  ")

    def test_completed_delivery_does_not_execute_again(self):
        self.claim = {"request_id": "request-1", "status": "succeeded", "claimed": False}
        self.run_worker()
        self.assertEqual(self.native, [])
        self.assertEqual([call[0] for call in self.calls], ["messages.read", "rpc.report"])

    def test_only_observed_completed_text_is_reported(self):
        for observation in [{"completed": False, "final_response": "x"},
                            {"completed": True, "error": "failure", "final_response": "x"},
                            {"completed": True, "final_response": " "},
                            {"completed": True, "final_text": "x"}, None]:
            with self.subTest(observation=observation):
                self.calls, self.native, self.observation = [], [], observation
                self.run_worker()
                self.assertEqual(len(self.native), 1)
                self.assertEqual(len(self.calls), 2)

    def test_cancel_before_claim_only(self):
        self.claim = {"request_id": "request-1", "status": "cancel_requested", "claimed": False}
        self.run_worker()
        self.assertEqual(self.native, [])
        self.assertEqual(self.calls[-1][1], {"request_id": "request-1", "report": {
            "kind": "cancel_ack", "not_started": True}})

    def test_uncertain_claim_or_host_failure_is_not_retried(self):
        def broken(action, args, context):
            self.calls.append(action)
            if action == "messages.read":
                return {"items": [item()]}
            raise RuntimeError("private error")
        self.assertIsNone(run_once(invoke=broken, context={}, run_conversation=self.run_native))
        self.assertEqual(self.calls, ["messages.read", "rpc.report"])
        self.assertEqual(self.native, [])
        self.calls = []
        def failed_native(*, user_message):
            raise RuntimeError("private error")
        self.assertIsNone(run_once(invoke=self.invoke, context={}, run_conversation=failed_native))
        self.assertEqual(len(self.calls), 2)


if __name__ == "__main__":
    unittest.main()
