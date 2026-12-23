# NextGen

Chat with your own NextGen model. It runs in [LM Studio](https://lmstudio.ai) on the same machine as the T3 Code server.

Replies come from your machine, but T3 Code may use another provider to write the thread title from your first message. Choose which one under **Settings → Threads → Text generation model**.

## Set up

1. Load your NextGen model in LM Studio.
2. Start LM Studio's server from its **Developer** tab, or run `lms server start`.
3. In T3 Code, pick **NextGen** in the model picker and send a message.

NextGen uses the loaded or downloaded model whose name contains "nextgen". If you have several, set `NEXTGEN_MODEL`.

## Change the address or model

Add these under **Settings → Providers → NextGen → Environment variables**:

| Variable           | Default                    | Use it to                                                   |
| ------------------ | -------------------------- | ----------------------------------------------------------- |
| `NEXTGEN_BASE_URL` | `http://localhost:1234/v1` | Reach LM Studio, or any OpenAI-compatible server, elsewhere |
| `NEXTGEN_MODEL`    | Found by name              | Choose an exact model name                                  |
| `NEXTGEN_API_KEY`  | None                       | Sign in to a server that needs a key. Mark it sensitive     |

To hide NextGen, turn it off in **Settings → Providers**. If you delete it, it comes back at the next start.

## What it can't do

NextGen is a small chat model. It can't read or edit files, run commands, use tools or see images, so use another provider for work on your code.

It remembers only the last few messages, and it shortens long ones. Keep each message to a line or a short paragraph.
