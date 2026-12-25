"""Local review page for SPEC-251 plate labels, served on 127.0.0.1 by the standard library.

measure: click the two edges of a plate in a full-resolution frame and get its width at 1536x864.
"""
import argparse
import json
import mimetypes
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlparse

import plates

PAGE = Path(__file__).resolve().parent / "page.html"


def make_server(get, post):
    """A server on 127.0.0.1 and a port the system picks. `get` maps a path to a function
    returning (content type, bytes); `post` maps a path to a function of the JSON body
    returning a JSON value. Nothing else is served."""
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            route = get.get(urlparse(self.path).path)
            if route is None:
                return self.send_error(404)
            self.reply(*route())

        def do_POST(self):
            route = post.get(urlparse(self.path).path)
            if route is None:
                return self.send_error(404)
            try:
                body = json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))) or b"{}")
                result = route(body)
            except (KeyError, ValueError, TypeError) as e:
                return self.send_error(400, str(e))
            self.reply("application/json", json.dumps(result).encode())

        def reply(self, content_type, data):
            self.send_response(200)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(data)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(data)

        def log_message(self, *args):
            pass

    return ThreadingHTTPServer(("127.0.0.1", 0), Handler)


def page():
    return "text/html; charset=utf-8", PAGE.read_bytes()


def measure_routes(frame):
    image = Path(frame).read_bytes()
    image_type = mimetypes.guess_type(str(frame))[0] or "application/octet-stream"

    def measure(body):
        width = round(plates.analysis_width(float(body["x1"]), float(body["x2"]),
                                            float(body["frame_w"]), float(body["frame_h"])), 1)
        print(f"plate width at 1536x864: {width} px (clicks at x={body['x1']} and x={body['x2']} "
              f"in a {body['frame_w']}x{body['frame_h']} frame)", flush=True)
        return {"width": width}

    return {"/": page, "/image": lambda: (image_type, image)}, {"/measure": measure}


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    sub = ap.add_subparsers(dest="command", required=True)
    m = sub.add_parser("measure", help="measure a plate width in one full-resolution frame")
    m.add_argument("--frame", required=True, type=Path, help="a saved main-stream frame (JPEG or PNG)")
    args = ap.parse_args()
    server = make_server(*measure_routes(args.frame))
    print(f"open http://127.0.0.1:{server.server_address[1]}/ and click the left and right plate edges; "
          "Ctrl-C to stop", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
