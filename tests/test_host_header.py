import threading
from http.server import BaseHTTPRequestHandler, HTTPServer

import pytest

from dicomweb_client import DICOMwebClient


@pytest.fixture
def host_servers():
    servers = []
    threads = []
    received = [[], []]

    def make_handler(index):
        class Handler(BaseHTTPRequestHandler):
            def _handle(self):
                length = int(self.headers.get('Content-Length') or 0)
                if length:
                    self.rfile.read(length)
                received[index].append(self.headers.get_all('Host'))
                if self.path == '/redirect':
                    self.send_response(307)
                    port = servers[1].server_address[1]
                    self.send_header(
                        'Location', f'http://localhost:{port}/target'
                    )
                    self.send_header('Content-Length', '0')
                    self.end_headers()
                else:
                    self.send_response(200)
                    self.send_header('Content-Length', '2')
                    self.end_headers()
                    self.wfile.write(b'[]')

            do_GET = _handle
            do_POST = _handle

            def log_message(self, *args):
                pass

        return Handler

    for i in range(2):
        server = HTTPServer(('127.0.0.1', 0), make_handler(i))
        servers.append(server)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        threads.append(thread)
    try:
        yield servers, received
    finally:
        for server in servers:
            server.shutdown()
            server.server_close()
        for thread in threads:
            thread.join()


@pytest.mark.parametrize('method', ['get', 'get-stream', 'post'])
@pytest.mark.parametrize('redirect', [False, True])
def test_host_header_includes_port_and_follows_redirect(
    host_servers, method, redirect
):
    servers, received = host_servers
    first = f'127.0.0.1:{servers[0].server_address[1]}'
    second = f'localhost:{servers[1].server_address[1]}'
    client = DICOMwebClient(f'http://{first}')
    url = f'http://{first}/' + ('redirect' if redirect else 'target')
    if method == 'post':
        response = client._http_post(url, data=b'x', headers={})
    else:
        response = client._http_get(url, stream=method == 'get-stream')
    response.close()
    assert received[0] == [[first]]
    assert received[1] == ([[second]] if redirect else [])


@pytest.mark.parametrize('method', ['get', 'post'])
def test_custom_host_header_is_preserved(host_servers, method):
    servers, received = host_servers
    url = f'http://127.0.0.1:{servers[0].server_address[1]}'
    client = DICOMwebClient(url, headers={'Host': 'dicom.example.org'})
    if method == 'post':
        client._http_post(url, data=b'x', headers={}).close()
    else:
        client._http_get(url).close()
    assert received[0] == [['dicom.example.org']]
