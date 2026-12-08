"""Dispatch a claimed request to the launcher's existing Hermes agent."""
import re

from .connector.adapter.interface import CallError


def _text(value):
    if not isinstance(value, str) or not value.strip():
        return False
    try:
        return len(value.encode("utf-8")) <= 4096
    except UnicodeError:
        return False


def _requests(invoke, context):
    args = {"limit": 100, "include_acked": True}
    cursors = set()
    while True:
        page = invoke("messages.read", args, context)
        if not isinstance(page, dict) or not isinstance(page.get("items"), list) or len(page["items"]) > 100:
            return
        candidates = {}
        for item in page["items"]:
            if not isinstance(item, dict):
                continue
            envelope = item.get("payload")
            if not isinstance(envelope, dict) or envelope.get("kind") != "rpc.request" or envelope.get("operation") != "turn.invoke":
                continue
            request_id, payload = envelope.get("request_id"), envelope.get("payload")
            if isinstance(request_id, str) and request_id.strip():
                # Two envelopes for the same ID cannot establish which text to execute.
                candidates[request_id] = (payload["text"] if request_id not in candidates
                                          and isinstance(payload, dict) and set(payload) == {"text"}
                                          and _text(payload["text"]) else None)
        for request_id, text in candidates.items():
            if text is not None:
                yield request_id, text
        cursor = page.get("next_cursor")
        if page.get("has_more") is not True or not isinstance(cursor, str) or not cursor or cursor in cursors:
            return
        cursors.add(cursor)
        args = {**args, "cursor": cursor}


def run_once(*, invoke, context: dict, run_conversation):
    """Handle one pending turn in inbox order; leave other deliveries intact."""
    try:
        for request_id, text in _requests(invoke, context):
            try:
                claim = invoke("rpc.report", {"request_id": request_id, "report": {"kind": "running"}}, context)
                if not isinstance(claim, dict) or claim.get("request_id") != request_id:
                    return
                if claim.get("claimed") is False:
                    if claim.get("status") == "cancel_requested":
                        # Core accepts this observation only if no worker ever won the claim.
                        invoke("rpc.report", {"request_id": request_id, "report": {"kind": "cancel_ack", "not_started": True}}, context)
                        return
                    continue
            except CallError as error:
                # A retained delivery may no longer be claimable by this binding.
                if error.code in {"not_found", "forbidden", "invalid_input"}:
                    continue
                raise
            proof = claim.get("claim_proof")
            if (claim.get("status") != "running" or claim.get("claimed") is not True
                    or not isinstance(proof, str) or re.fullmatch(r"[0-9a-f]{64}", proof) is None):
                return
            observation = run_conversation(user_message=text)
            if (isinstance(observation, dict) and observation.get("completed") is True
                    and not observation.get("error") and isinstance(observation.get("final_response"), str)
                    and observation["final_response"].strip()):
                invoke("rpc.report", {"request_id": request_id, "report": {"kind": "result", "result": observation["final_response"]}, "claim_proof": proof}, context)
            return
    except Exception:
        # All ambiguous transport and host failures are deliberately opaque;
        # neither retry nor manufacture a terminal outcome.
        return None
    return None
