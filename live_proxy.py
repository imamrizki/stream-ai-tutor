"""Live-streaming proxy for the player (prototype).

POST /api/stream   body: {"question": str, "board": [object, ...]?}
  - no "board"  -> a new lesson
  - with "board" -> the student interrupted; continue on the same board ("mode":"continue")

Response: text/event-stream, one `data: {"t": "<text delta>"}` per chunk, then `data: [DONE]`.
The API key stays on the server and never reaches the browser.

Configuration (environment variables):
  LIVE_API_KEY    key for an OpenAI-compatible chat-completions endpoint (e.g. OpenRouter). If unset, MOCK mode.
  LIVE_MODEL      model id, e.g. an OpenRouter model id
  LIVE_BASE_URL   default https://openrouter.ai/api/v1/chat/completions
  LIVE_MOCK=1     force mock mode (streams a canned lesson, no network, no cost)
"""
import json
import os
import time
import urllib.request

ROOT = os.path.dirname(os.path.abspath(__file__))
MAX_BODY = 200_000
MAX_TOKENS = 8000
BASE_URL = os.environ.get("LIVE_BASE_URL", "https://openrouter.ai/api/v1/chat/completions")


def _system_prompt():
    # The frozen protocol, exactly as the benchmark sent it.
    with open(os.path.join(ROOT, "protocol", "PROTOCOL.md"), encoding="utf-8") as f:
        return f.read()


def _canned_lesson():
    with open(os.path.join(ROOT, "scenarios", "r1-quadratic.json"), encoding="utf-8") as f:
        return json.dumps(json.load(f), ensure_ascii=False, separators=(",", ":"))


def _canned_continue(question, n):
    step = {"title": "Answer (mock)", "say": "Mock reply to: " + question[:80],
            "ops": [{"op": "write", "id": "mock-answer-%d" % n, "x": 60, "y": 800,
                     "text": "(mock) " + question[:60], "size": 36, "color": "red"}]}
    return json.dumps({"steps": [step]}, ensure_ascii=False, separators=(",", ":"))


def _validate(req):
    q = req.get("question")
    if not isinstance(q, str) or not q.strip() or len(q) > 2000:
        return "question must be a non-empty string (max 2000 chars)"
    board = req.get("board")
    if board is not None and not (isinstance(board, list) and len(board) <= 300
                                  and all(isinstance(o, dict) for o in board)):
        return "board must be a list of objects (max 300)"
    return None


def _user_message(req):
    if req.get("board") is None:
        return json.dumps({"question": req["question"].strip()}, ensure_ascii=False)
    return json.dumps({"mode": "continue", "question": req["question"].strip(), "board": req["board"]},
                      ensure_ascii=False)


def _emit(h, text):
    h.wfile.write(("data: " + json.dumps({"t": text}, ensure_ascii=False) + "\n\n").encode("utf-8"))
    h.wfile.flush()


def _stream_mock(h, req, delay=0.03, size=30):
    text = _canned_lesson() if req.get("board") is None else _canned_continue(req["question"], int(time.time()))
    time.sleep(0.3)  # fake time-to-first-token
    for i in range(0, len(text), size):
        _emit(h, text[i:i + size])
        time.sleep(delay)


def _stream_upstream(h, req, key, model):
    body = json.dumps({
        "model": model, "stream": True, "max_tokens": MAX_TOKENS,
        "messages": [{"role": "system", "content": _system_prompt()},
                     {"role": "user", "content": _user_message(req)}],
    }).encode("utf-8")
    up = urllib.request.Request(BASE_URL, data=body, method="POST", headers={
        "Authorization": "Bearer " + key, "Content-Type": "application/json"})
    with urllib.request.urlopen(up, timeout=240) as r:
        for raw in r:  # one SSE line at a time, so deltas are forwarded as they arrive
            line = raw.decode("utf-8", "replace").strip()
            if not line.startswith("data:"):
                continue
            data = line[5:].strip()
            if data == "[DONE]":
                break
            try:
                ch = (json.loads(data).get("choices") or [{}])[0]
            except ValueError:
                continue
            piece = (ch.get("delta") or {}).get("content")
            if piece:
                _emit(h, piece)


def handle(h):
    """Handle one POST /api/stream on an http.server handler `h`."""
    n = int(h.headers.get("Content-Length", 0))
    if n <= 0 or n > MAX_BODY:
        h.send_error(400, "bad body size")
        return
    try:
        req = json.loads(h.rfile.read(n))
    except ValueError:
        h.send_error(400, "invalid json")
        return
    err = _validate(req) if isinstance(req, dict) else "body must be an object"
    if err:
        h.send_error(400, err)
        return

    key = os.environ.get("LIVE_API_KEY")
    model = os.environ.get("LIVE_MODEL")
    mock = os.environ.get("LIVE_MOCK") == "1" or not key or not model

    h.send_response(200)
    h.send_header("Content-Type", "text/event-stream")
    h.send_header("X-Live-Mode", "mock" if mock else "live")
    h.end_headers()
    try:
        if mock:
            _stream_mock(h, req)
        else:
            _stream_upstream(h, req, key, model)
        h.wfile.write(b"data: [DONE]\n\n")
        h.wfile.flush()
    except (BrokenPipeError, ConnectionResetError):
        pass  # the browser aborted (student interrupted): stop quietly
    except Exception as e:  # noqa: BLE001
        msg = str(e).replace(key, "***") if key else str(e)
        try:
            h.wfile.write(("data: " + json.dumps({"error": type(e).__name__ + ": " + msg[:300]}) + "\n\n").encode())
            h.wfile.flush()
        except OSError:
            pass
