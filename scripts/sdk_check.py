"""Verify compatibility with the official OpenAI Python SDK: only base_url changes.  pip install openai"""
from openai import OpenAI

client = OpenAI(base_url="http://localhost:8080/v1", api_key="unused-in-phase1")

print([m.id for m in client.models.list().data])

resp = client.chat.completions.create(
    model="mock-chat", messages=[{"role": "user", "content": "hello"}]
)
print("non-stream:", resp.choices[0].message.content[:60], resp.usage)

stream = client.chat.completions.create(
    model="mock-chat",
    messages=[{"role": "user", "content": "hello"}],
    stream=True,
    stream_options={"include_usage": True},
)
text = ""
for chunk in stream:
    if chunk.choices:
        text += chunk.choices[0].delta.content or ""
    if chunk.usage:
        print("usage:", chunk.usage)
print("stream:", text[:60])
