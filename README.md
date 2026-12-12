# bittorrent-model-source-plugin

BitTorrent model-source plugin for Mesh LLM. It lets a Mesh LLM host fetch a
model file from a BitTorrent swarm (Pirate Face) through the host's
model-source capability, instead of always pulling the file from the
Hugging Face hub.

## Status

Scaffold. The design is settled in
[Mesh-LLM/mesh-llm#3354](https://github.com/Mesh-LLM/mesh-llm/issues/3354);
there is no code here yet.

## Scope

In the intended v1:

- A provider for the host `model-source` capability: `availability` and
  `fetch`, per file, writing into the existing Hugging Face cache layout so
  installed-model discovery is unchanged.
- Torrents come from Pirate Face's open HTTP API, which lists an immutable
  revision plus a per-file `sha256` that matches the hub's, so existing
  verification still applies.
- `hf`, `hf+pf` and `pf` ordering stays host policy, and the plugin is
  user-installed and off by default.

Out of scope for v1: seeding back, layer packages, a provider-owned cache
layout, and making admission to a mesh depend on swarm availability.

## Licence

Apache-2.0, matching the other Mesh LLM plugin repositories.
