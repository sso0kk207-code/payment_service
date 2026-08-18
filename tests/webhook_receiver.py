from fastapi import FastAPI, Request

app = FastAPI()
received = []


@app.post("/webhook")
async def webhook(request: Request):
    body = await request.json()
    received.append(body)
    print("WEBHOOK RECEIVED:", body, flush=True)
    return {"ok": True}


@app.get("/received")
async def get_received():
    return received
