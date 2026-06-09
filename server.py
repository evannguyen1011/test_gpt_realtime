"""
GPT Realtime Proxy — Python
pip install aiohttp
python server.py
Mở: http://localhost:3000
"""
import asyncio
import pathlib
import aiohttp
from aiohttp import web

HTML = pathlib.Path(__file__).with_name('index.html').read_text(encoding='utf-8')
PORT = 3000


async def index(req):
    return web.Response(text=HTML, content_type='text/html', charset='utf-8')


async def ws_proxy(req):
    api_key = req.rel_url.query.get('apiKey', '')
    model   = req.rel_url.query.get('model', 'gpt-realtime-2')

    if not api_key:
        raise web.HTTPBadRequest(text='API key trống')

    browser = web.WebSocketResponse()
    await browser.prepare(req)
    print(f'[+] model: {model}')

    try:
        async with aiohttp.ClientSession() as session:
            async with session.ws_connect(
                f'wss://api.openai.com/v1/realtime?model={model}',
                headers={'Authorization': f'Bearer {api_key}'},
            ) as openai:
                print('    OpenAI WS: open')

                async def b2o():
                    async for msg in browser:
                        if msg.type == aiohttp.WSMsgType.TEXT:
                            await openai.send_str(msg.data)
                        elif msg.type in (aiohttp.WSMsgType.CLOSE, aiohttp.WSMsgType.ERROR):
                            break

                async def o2b():
                    async for msg in openai:
                        if msg.type == aiohttp.WSMsgType.TEXT:
                            await browser.send_str(msg.data)
                        elif msg.type in (aiohttp.WSMsgType.CLOSE, aiohttp.WSMsgType.ERROR):
                            break

                tasks = [asyncio.create_task(b2o()), asyncio.create_task(o2b())]
                done, pending = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
                for t in pending:
                    t.cancel()
                    try: await t
                    except: pass

    except aiohttp.ClientError as e:
        print(f'    Lỗi OpenAI: {e}')
        if not browser.closed:
            await browser.send_json({'type': 'error', 'error': {'message': str(e)}})

    print('[-] Kết nối đóng')
    return browser


async def list_models(req):
    api_key = req.rel_url.query.get('apiKey', '')
    if not api_key:
        raise web.HTTPBadRequest(text='API key trống')
    async with aiohttp.ClientSession() as session:
        async with session.get(
            'https://api.openai.com/v1/models',
            headers={'Authorization': f'Bearer {api_key}'},
        ) as r:
            return web.Response(
                body=await r.read(),
                content_type='application/json',
                status=r.status,
            )


app = web.Application()
app.router.add_get('/', index)
app.router.add_get('/ws', ws_proxy)
app.router.add_get('/models', list_models)

if __name__ == '__main__':
    print(f'\n=== GPT Realtime Proxy ===')
    print(f'Mở trình duyệt: http://localhost:{PORT}\n')
    web.run_app(app, host='0.0.0.0', port=PORT, access_log=None)
