# Abandoned embedding requests

- Generated: 2026-10-23T00:05:01Z by `tools/cachereplay -mode abandon`
- Sent 400 requests at once, each abandoned by its client after 150ms; 2 completed in time; every client was gone after 254ms.
- Inputs the service put into inference batches (`te_batch_next_size_sum`): 15 by the time every client was gone, 15 in total; its queue was empty and idle after 300ms.
- Embed requests the service counted as successful (`te_embed_success`): 2.
