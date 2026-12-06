# Platform media input

## Shared path

Platform transports only normalize messages. `nekopower/host/platform_input.py`
validates and persists metadata and same-scope quote snapshots. Signed download
URLs are never placed in model prompts. Native owner DMs send the structured
content to `/internal/platform/dialogue`; other admitted conversations use the
service-only `/internal/platform/media` endpoint. Both use the same
`utils/platform_media.py` resolver in Main.

- Images are decoded, resized and re-encoded as JPEG, stripping source metadata.
  Owner Core receives them through its existing request-local `turn_images`
  contract, not the next desktop message's pending-image queue. Scoped dialogue
  receives the same pixels through `ChannelService.run_dialogue_turn(images=...)`.
- Voice uses an explicit platform transcript when supplied. Otherwise PyAV
  decodes in-memory bytes to mono 16 kHz PCM16 and Main uses the desktop offline
  ASR provider selection, language and provider preference. No microphone or
  realtime voice session is created.
- PDF/DOCX/XLSX/PPTX use the desktop document parser. UTF-8 TXT/MD/CSV/JSON/LOG
  use bounded text decoding. No attachment is executed.
- Quote resolution remains same-character, same-platform and same-conversation;
  references do not expand recursively or fetch arbitrary old messages.

There is no new QQ persona, reply model, memory store or private-context access
for groups. Extraction does not retrieve conversation history. Request-local
extracted evidence does not overwrite the ledger's original author text, and
is not added to canonical owner-fact extraction as the owner's own assertion.
The existing `platform_owner` history marker still excludes duplicate extraction.

## Limits and failure semantics

Defaults live in `config/nekopower_settings.py`:

- At most 8 processed attachments and 4 delivered images per turn.
- 8 MiB per download, 16 MiB aggregate accepted bytes; a download that crosses
  the remaining aggregate allowance is rejected after the bounded fetch.
- Image input at most 20 million pixels; output at most 1536 pixels per edge
  and 512 KiB per image. GIF/WebP animation contributes only the first frame,
  explicitly labelled in evidence.
- Audio at most 120 seconds; ASR at most 25 seconds per attachment.
- Download at most 10 seconds; extraction at most 45 seconds after admission
  to the resolver (at most 10 seconds waiting for a resolver slot).
- Aggregate extracted text at most 8000 characters. Owner model input receives
  a further 4000-token cap; group input retains its existing 4000-token budget.
- Two concurrent extraction jobs and two CPU parsing workers. A timed-out parser
  stays counted until its underlying thread really finishes; cancellation is
  not represented as forced termination of a Python worker thread.
- Up to 16 in-memory extraction results, TTL 5 minutes. Lost HTTP waiters rejoin
  an in-flight extraction; this is not durable ASR deduplication across restarts.

Downloads disable environment proxies, cookies and automatic decompression.
Every redirect is checked, and the connector uses only the already-validated
public DNS results. Private, loopback, link-local and embedded-address targets,
credential-bearing URLs, non-HTTP(S) schemes and nonstandard ports are rejected.
Audio demuxers cannot open external resources.

Each attachment is labelled `image_attached`, `transcribed`,
`platform_transcript`, `extracted` or `unavailable`, with a stable failure code.
Partial success survives later failures/timeouts. Text-only group models receive
an explicit `vision_unavailable` result instead of an image they cannot read.
A whole media-service failure retains the honest metadata-only fallback.

Known gaps: raw QQ SILK without a platform transcript is not decoded; video is
not interpreted; scanned PDF/image-only Office OCR is not added; legacy Office,
macros and arbitrary archives/executables are not supported. Signed URLs may
expire. A quoted image's pixels are not recursively loaded.

## Invocation cost

| Scenario | Before | After | Change |
| --- | --- | --- | --- |
| Text / reference only | Existing reply orchestration | Same | No new model calls |
| Image | Metadata only in existing reply | Actual pixels in existing vision path | Additional image tokens; existing Core vision fallback may be used |
| Voice with supplied transcript | Transcript metadata | Transcript evidence | No ASR call |
| Voice without transcript | Metadata only | One shared offline ASR invocation per recording, then existing reply | Provider may segment the recording internally; audio billing/latency added |
| Document | Filename only | Local parsing then existing reply | Additional input tokens, no separate document LLM |

Reply output limits and persona orchestration are unchanged. Real provider token
usage, first-token latency and the user's original QQ attachments have not been
measured in this implementation pass. Network/ASR are faked in automated tests;
image/audio/document decoding, Core ingress and scoped dialogue are exercised.


## QQ voice label compatibility

A read-only inspection of local inbound metadata on 2026-12-07 confirmed a QQ
recording with `content_type="voice"`, an `.amr` filename and a nonempty
`asr_refer_text`. The QQ transport now maps this non-MIME label to the common
`audio` kind while retaining the original content type. Previously it became
`file`, bypassing both transcript consumption and audio decoding.

Regression tests cover private/group events through actual transport conversion,
shared normalization and media resolution. Supplied transcripts require neither
a download nor an ASR call; without one, the shared decode/ASR path is used
(WAV bytes and a mocked provider in tests, not a claimed live AMR/SILK test).
Existing persisted records are not rewritten or replayed. Restart the adapter
process and resend the recording to exercise the fix in the running service.
